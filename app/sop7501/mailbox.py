"""只读读取 customs@hubs-scs.com 收件箱里 T-Link 发来的 7501 / 账单邮件（SOP 第 1 步）。

过滤规则与独立脚本 7501-sop-automation/email_fetcher.py 一致：
- 7501：实际发件人是 chb.sea@tlinklogistics.com 且主题含 TLL Entry Document；
- 账单：主题含 INVOICE、CREDIT NOTE / MEMO（贷项）或 DEBIT NOTE / MEMO（借项）且发件人是 @tlinklogistics.com
  （SOP 第 3 步：补账和贷项关联原账单。贷项单主题里没有 INVOICE，原脚本会把它拦掉）；
- 主题以 Fw/Fwd/Re/转发/回复 开头的一律不算；配置的邮箱不是指定收件箱时直接报错，不换邮箱。
与原脚本不同的是：始终以只读方式打开收件箱、用 BODY.PEEK 读取，不改变邮件的已读/未读状态；
是否处理过按 Message-ID 记在数据库里（见 service.py），所以按日期（SINCE）搜索，不用 UNSEEN。
邮件一律用 UID 读取：共用邮箱里随时有人删除、移动邮件，序号会整体前移，
原脚本先按序号读邮件头、再按序号下载正文，会下载到别的邮件（漏抓、重复、PDF 挂错运单号）。
第一次运行按日期往回搜，之后记住读到的最大 UID，只读比它新的邮件（腾讯企业邮箱不支持按发件人/主题搜索，
加了条件也返回全部邮件，所以不靠服务器筛选）。
账号从环境变量读取：SOP7501_IMAP_USER / SOP7501_IMAP_PASS（可选 SOP7501_IMAP_HOST）。
"""
from __future__ import annotations

import email
import hashlib
import imaplib
import os
import re
from dataclasses import dataclass
from datetime import date, datetime
from email.header import decode_header
from email.message import Message
from email.utils import parseaddr, parsedate_to_datetime
from typing import Iterator, List, Optional, Tuple

from app.sop7501.pdf_parser import extract_mbl_from_filename

FORWARD_PREFIX_RE = re.compile(r"^\s*(?:fw|fwd|re|转发|回复)\s*[:：]", re.IGNORECASE)
MBL_TEXT_RE = re.compile(r"\bMBL(?:\s*(?:No\.?|Number|#|:))?\s*[:#]?\s*([A-Za-z0-9_-]+)", re.IGNORECASE)
# IMAP 的日期必须是英文月份；strftime("%b") 受系统区域设置影响，中文 Windows 上可能不是英文
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_UID_RE = re.compile(rb"UID (\d+)")
_ADJUST_SUBJECT_RE = re.compile(r"\b(?:CREDIT|DEBIT)\s+(?:NOTE|MEMO)\b", re.IGNORECASE)
# 被拦截的邮件里，来自 T-Link 或主题含 TLL 的（多为同事转发的 7501 邮件）记入拦截日志，其余只计数
_NEAR_MISS_RE = re.compile(r"\bTLL\b", re.IGNORECASE)
HEADER_BATCH = 200


@dataclass
class MailConfig:
    host: str
    user: str
    password: str
    expected_mailbox: str = "customs@hubs-scs.com"
    required_sender: str = "chb.sea@tlinklogistics.com"
    subject_kw: str = "TLL Entry Document"
    invoice_subject_kw: str = "INVOICE"


def config_from_env() -> Optional[MailConfig]:
    """未配置账号或密码时返回 None（定时抓邮件不启用，页面上提示）。"""
    user = (os.getenv("SOP7501_IMAP_USER") or "").strip()
    password = os.getenv("SOP7501_IMAP_PASS") or ""
    if not user or not password:
        return None
    return MailConfig(
        host=(os.getenv("SOP7501_IMAP_HOST") or "imap.exmail.qq.com").strip(),
        user=user,
        password=password,
        expected_mailbox=(os.getenv("SOP7501_EXPECTED_MAILBOX") or "customs@hubs-scs.com").strip(),
    )


def decode_text(data: object) -> str:
    if data is None:
        return ""
    if isinstance(data, str):
        return data
    if not isinstance(data, (bytes, bytearray)):
        return str(data)
    for encoding in ("utf-8", "gb18030", "gbk", "latin1"):
        try:
            return bytes(data).decode(encoding)
        except UnicodeDecodeError:
            continue
    return bytes(data).decode("utf-8", errors="replace")


def decode_mime_header(raw_val: Optional[str]) -> str:
    """解码 RFC2047 标题的所有分段（rpa_tools/email_tools 只取了第一段）。"""
    if not raw_val:
        return ""
    parts: List[str] = []
    for chunk, charset in decode_header(raw_val):
        if isinstance(chunk, bytes):
            if charset:
                try:
                    parts.append(chunk.decode(charset, errors="replace"))
                    continue
                except (LookupError, UnicodeDecodeError):
                    pass
            parts.append(decode_text(chunk))
        else:
            parts.append(str(chunk))
    return "".join(parts).strip()


def extract_email_body(msg: Message) -> str:
    text_parts: List[str] = []
    html_parts: List[str] = []
    for part in msg.walk() if msg.is_multipart() else [msg]:
        if part.is_multipart():
            continue
        if "attachment" in str(part.get("Content-Disposition") or "").lower():
            continue
        payload = part.get_payload(decode=True)
        if not payload:
            continue
        charset = part.get_content_charset()
        try:
            decoded = payload.decode(charset, errors="replace") if charset else decode_text(payload)
        except LookupError:
            decoded = decode_text(payload)
        ctype = part.get_content_type()
        if ctype == "text/plain":
            text_parts.append(decoded)
        elif ctype == "text/html":
            html_parts.append(decoded)
    if text_parts:
        return "\n".join(text_parts)
    if html_parts:
        return re.sub(r"<[^>]+>", " ", "\n".join(html_parts))
    return ""


def parse_email_date(raw_date: Optional[str]) -> Optional[datetime]:
    """邮件 Date 头转成服务器本地时间（不带时区）；解析不了返回 None。"""
    if not raw_date:
        return None
    try:
        dt = parsedate_to_datetime(raw_date)
    except Exception:  # noqa: BLE001
        return None
    if dt is None:
        return None
    return dt.astimezone().replace(tzinfo=None) if dt.tzinfo else dt


def extract_mbl_for_sop(subject: str, body: str, attachment_filename: str) -> str:
    """SOP：取第一个 _ 之前的完整运单号，保留字母和前导零。"""
    for source in (subject, body):
        m = MBL_TEXT_RE.search(source or "")
        if m:
            token = m.group(1).strip()
            if "_" in token:
                token = token.split("_", 1)[0]
            if token:
                return token
    return extract_mbl_from_filename(attachment_filename)


def safe_filename(name: str) -> str:
    return re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", (name or "").strip()) or "attachment.pdf"


def build_sop_attachment_name(mbl: str, original_filename: str) -> str:
    """附件命名为「运单号－原文件名」，原文件名已带运单号时不重复加。"""
    clean_orig = safe_filename(original_filename)
    if not mbl or clean_orig.startswith((f"{mbl}－", f"{mbl}-", f"{mbl}_")):
        return clean_orig
    return f"{mbl}－{clean_orig}"


def evaluate_sop_email_filter(from_addr: str, subject: str, cfg: MailConfig) -> Tuple[Optional[str], str]:
    """返回 (邮件类型, 拦截原因)：('7501', '') / ('invoice', '') / (None, 原因)。"""
    sender = (from_addr or "").strip().lower()
    subj = (subject or "").strip()
    if FORWARD_PREFIX_RE.match(subj):
        return None, "主题含转发/回复前缀(Fw/Fwd/Re/转发/回复)，按SOP一律不算"
    required_sender = cfg.required_sender.strip().lower()
    if sender == required_sender and cfg.subject_kw.lower() in subj.lower():
        return "7501", ""
    is_bill = (cfg.invoice_subject_kw and cfg.invoice_subject_kw.lower() in subj.lower()) or _ADJUST_SUBJECT_RE.search(subj)
    if is_bill and sender.endswith("@tlinklogistics.com"):
        return "invoice", ""
    if sender != required_sender:
        return None, f"实际发件人({sender or '空'})不是 {cfg.required_sender}"
    return None, f"主题未包含 '{cfg.subject_kw}'"


def is_near_miss(from_addr: str, subject: str) -> bool:
    return (from_addr or "").lower().endswith("@tlinklogistics.com") or bool(_NEAR_MISS_RE.search(subject or ""))


def looks_like_pdf(data: bytes) -> bool:
    """PDF 文件头应在前 1024 字节内（下载出错时内容会是乱码）。"""
    return b"%PDF-" in data[:1024]


def message_key(message_id: str, from_addr: str, subject: str, raw_date: str) -> str:
    """邮件的唯一标识：优先 Message-ID；没有时用发件人 + 主题 + 日期的哈希。"""
    mid = (message_id or "").strip().strip("<>").strip().lower()
    if mid:
        return mid
    raw = f"{from_addr}|{subject}|{raw_date}".encode("utf-8", errors="replace")
    return "nomid-" + hashlib.sha1(raw).hexdigest()


def imap_date(d: date) -> str:
    return f"{d.day:02d}-{_MONTHS[d.month - 1]}-{d.year}"


@dataclass
class MailHeader:
    uid: bytes
    key: str
    subject: str
    from_addr: str
    raw_date: str
    received_at: Optional[datetime]


@dataclass
class PdfAttachment:
    original_name: str
    payload: bytes


class Mailbox:
    """只读打开收件箱。用法：with Mailbox(cfg) as mb: ..."""

    def __init__(self, cfg: MailConfig, timeout: int = 60):
        if cfg.expected_mailbox and cfg.user.strip().lower() != cfg.expected_mailbox.strip().lower():
            raise ValueError(f"SOP 硬性规则：配置邮箱({cfg.user})不是指定收件箱({cfg.expected_mailbox})，禁止换邮箱")
        self.cfg = cfg
        self.timeout = timeout
        self.conn: Optional[imaplib.IMAP4_SSL] = None
        self.uidvalidity: Optional[str] = None

    def __enter__(self) -> "Mailbox":
        conn = imaplib.IMAP4_SSL(self.cfg.host, timeout=self.timeout)
        try:
            conn.login(self.cfg.user, self.cfg.password)
            typ, _ = conn.select("INBOX", readonly=True)
            if typ != "OK":
                raise RuntimeError("无法打开收件箱 INBOX")
            _, data = conn.response("UIDVALIDITY")
            self.uidvalidity = (data[0].decode() if data and data[0] else None)
        except Exception:
            try:
                conn.logout()
            except Exception:  # noqa: BLE001
                pass
            raise
        self.conn = conn
        return self

    def __exit__(self, *exc) -> None:
        if self.conn is None:
            return
        for fn in (self.conn.close, self.conn.logout):
            try:
                fn()
            except Exception:  # noqa: BLE001
                pass
        self.conn = None

    def _uid_search(self, *criteria: str) -> List[bytes]:
        status, data = self.conn.uid("SEARCH", *criteria)
        if status != "OK":
            raise RuntimeError(f"IMAP 搜索邮件失败：{' '.join(criteria)}")
        return sorted(set((data[0] or b"").split()), key=int, reverse=True)

    def search_since(self, since: date) -> List[bytes]:
        """since 当天及以后的邮件 UID（新的在前）。"""
        return self._uid_search("SINCE", imap_date(since))

    def search_after_uid(self, uid: int) -> List[bytes]:
        """UID 大于 uid 的邮件（新的在前）。没有新邮件时服务器仍会返回最后一封，这里过滤掉。"""
        return [u for u in self._uid_search("UID", f"{uid + 1}:*") if int(u) > uid]

    def headers(self, uids: List[bytes]) -> Iterator[MailHeader]:
        """分批只取邮件头（不下载附件，不改已读状态）。"""
        for start in range(0, len(uids), HEADER_BATCH):
            batch = uids[start:start + HEADER_BATCH]
            status, data = self.conn.uid("FETCH", b",".join(batch), "(BODY.PEEK[HEADER.FIELDS (FROM SUBJECT DATE MESSAGE-ID)])")
            if status != "OK":
                raise RuntimeError("IMAP 读取邮件头失败")
            for item in data or []:
                if not isinstance(item, tuple):
                    continue
                m = _UID_RE.search(item[0])
                if not m:
                    continue
                hdr = email.message_from_bytes(item[1])
                subject = decode_mime_header(hdr.get("Subject", ""))
                _, from_addr = parseaddr(hdr.get("From", ""))
                from_addr = from_addr.strip().lower()
                raw_date = str(hdr.get("Date") or "")
                yield MailHeader(
                    uid=m.group(1),
                    key=message_key(str(hdr.get("Message-ID") or ""), from_addr, subject, raw_date),
                    subject=subject,
                    from_addr=from_addr,
                    raw_date=raw_date,
                    received_at=parse_email_date(raw_date),
                )

    def fetch_message(self, uid: bytes) -> Optional[Message]:
        """按 UID 下载整封邮件；邮件已被删除或移走时返回 None。"""
        status, data = self.conn.uid("FETCH", uid, "(BODY.PEEK[])")
        if status != "OK":
            raise RuntimeError(f"IMAP 读取邮件 UID {uid.decode()} 失败")
        for part in data or []:
            if isinstance(part, tuple) and len(part) > 1 and part[1]:
                return email.message_from_bytes(part[1])
        return None


def pdf_attachments(msg: Message) -> List[PdfAttachment]:
    """邮件里的 PDF 附件（含 inline 方式附带的 PDF）。"""
    found: List[PdfAttachment] = []
    for part in msg.walk():
        if part.is_multipart():
            continue
        raw_fname = part.get_filename()
        ctype = part.get_content_type()
        disp = str(part.get("Content-Disposition") or "").lower()
        if not raw_fname and ctype != "application/pdf":
            continue
        if not raw_fname and "attachment" not in disp and "inline" not in disp:
            continue
        name = decode_mime_header(raw_fname) if raw_fname else "attachment.pdf"
        if not name.lower().endswith(".pdf"):
            continue
        payload = part.get_payload(decode=True)
        if payload:
            found.append(PdfAttachment(original_name=name, payload=payload))
    return found
