"""7501 税单与报关行账单核对：抓邮件 → 保存 PDF → 识别 → 核对 → 写入两张登记表。

由独立脚本 7501-sop-automation 移植，不再生成 Excel，结果存在 MongoDB，由页面 /business/sop7501 展示：
  sop7501_files      每个 PDF 一条（_id = 文件内容的 SHA-256，同一文件只存一份），含识别结果和来源邮件
  sop7501_emails     处理过的邮件（_id = Message-ID），用来去重；只记合格邮件和疑似相关的拦截邮件
  sop7501_tax_rows   税单登记（原「税单登记.xlsx」Sheet1）
  sop7501_bill_rows  税单及清关费账单登记（原「税单及清关费账单登记.xlsx」Sheet1）
  sop7501_runs       每次运行的记录（抓了哪些邮件、拦截了哪些、识别失败的文件、核对结果统计）
  sop7501_state      运行锁（_id=lock）、定时计划（_id=schedule）、当前核对说明和统计（_id=state）
  sop7501_reviews    人工处理：账单结案（_id=bill:<申报号|Entry>）、确认 ACE 接受版本（_id=version:<Entry>），含历史
PDF 存在 MongoDB（GridFS：sop7501_pdf.files / sop7501_pdf.chunks，文件名 = SHA-256），换部署目录也能取到；
qingguan_backend/file/sop7501/<SHA-256>.pdf 只是本机缓存（可用 SOP7501_FILE_DIR 改成其他绝对路径），缺了会从库里取回。
升级前下载的 PDF 只在当时的后端目录里：每次运行开始时自动存进库，也可以运行 python -m app.sop7501.migrate_pdfs。

每次运行都用库里全部已识别的 PDF 重新核对（账单可能比 7501 先到），按固定主键更新登记表、再删掉
不再出现的行，页面不会读到空表。Record Date 是第一次收到该 PDF 的日期，不随重新核对变化。
同一时间只有一个运行（Mongo 锁，带过期时间，进程崩溃后锁会自动失效）。
"""
from __future__ import annotations

import hashlib
import imaplib
import json
import os
import threading
import time
import traceback
import uuid
from dataclasses import asdict, fields
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import gridfs
from loguru import logger
from pymongo import ASCENDING, DESCENDING, ReplaceOne
from pymongo.errors import DuplicateKeyError

from app.db_mongo import db
from app.sop7501 import mailbox
from app.sop7501.pdf_parser import Parsed7501, ParsedInvoice, extract_mbl_from_filename, parse_pdf_file
from app.sop7501.reconciler import AuditEvent, BillRegisterRow, TaxRegisterRow, reconcile_all

FILES = "sop7501_files"
EMAILS = "sop7501_emails"
TAX_ROWS = "sop7501_tax_rows"
BILL_ROWS = "sop7501_bill_rows"
RUNS = "sop7501_runs"
STATE = "sop7501_state"
REVIEWS = "sop7501_reviews"
PDF_BUCKET = "sop7501_pdf"  # GridFS，PDF 正本

# 识别逻辑改动后加 1：下次运行会重新识别所有 PDF
# 2：账单单号保留后缀、区分账单/贷项/借项、识别只有服务费的账单（SOP 第 3 步补账和贷项关联）
PARSER_VERSION = 3  # 3：贷项单读取 DATE 栏的日期
# 邮件过滤规则改动后加 1：下次运行按 BACKFILL_DAYS 重新扫一遍，之前被拦截的邮件重新判断
# 2：接收 T-Link 的 CREDIT NOTE / DEBIT NOTE（贷项、借项）邮件
MAIL_FILTER_VERSION = 2
# PDF 的本机缓存目录（正本在 MongoDB）。默认放在后端代码目录下，不随启动目录变化
FILE_DIR = Path(os.getenv("SOP7501_FILE_DIR") or Path(__file__).resolve().parents[2] / "file" / "sop7501")
INTERVAL_MINUTES = max(5, int(os.getenv("SOP7501_INTERVAL_MINUTES") or 30))
# 第一次运行往回抓多少天的邮件；之后从上次成功抓取的日期往前 OVERLAP_DAYS 天开始搜（按 Message-ID 去重）
BACKFILL_DAYS = max(1, int(os.getenv("SOP7501_BACKFILL_DAYS") or 30))
OVERLAP_DAYS = 3
MAX_PDF_ATTEMPTS = 3  # 附件内容不是 PDF（下载出错）或邮件读取出错时最多尝试几次
MAX_PARSE_ATTEMPTS = 3  # PDF 识别出错时最多尝试几次，之后记为识别失败（重新上传同一文件会再识别）
# 运行中每读一批邮件头、每封邮件、每个文件都会续期；进程被强行结束时，最多这么久之后锁自动失效
LOCK_TTL = timedelta(minutes=10)
MAX_LOGGED = 300  # 运行记录里每类明细最多保存多少条
SCHEDULER_DISABLED = (os.getenv("SOP7501_SCHEDULER") or "").strip().lower() in ("0", "false", "off", "no")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(dt: Optional[datetime]) -> Optional[datetime]:
    """Mongo 读出来的时间不带时区（存的是 UTC），补上 UTC。"""
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def iso(dt: Optional[datetime]) -> Optional[str]:
    dt = _aware(dt)
    return dt.isoformat() if dt else None


def _day(dt: Optional[datetime]) -> Optional[str]:
    """业务日期（收到日期、进口日期等）只保留年月日，按字符串返回，避免时区换算改变日期。"""
    return dt.strftime("%Y-%m-%d") if isinstance(dt, (datetime, date)) else None


def _local_day(dt: Optional[datetime]) -> Optional[str]:
    dt = _aware(dt)
    return dt.astimezone().strftime("%Y-%m-%d") if dt else None


def _local_time(dt: Optional[datetime]) -> Optional[str]:
    """邮件时间（已是服务器本地时间、不带时区）转成显示用的字符串。"""
    return dt.strftime("%Y-%m-%d %H:%M") if isinstance(dt, datetime) else None


def file_path(file_id: str) -> Path:
    """本机缓存的位置。PDF 正本在 MongoDB，读取用 pdf_path()。"""
    return FILE_DIR / f"{file_id}.pdf"


def _bucket() -> gridfs.GridFSBucket:
    return gridfs.GridFSBucket(db, bucket_name=PDF_BUCKET)


def _in_mongo(file_id: str) -> bool:
    return db[f"{PDF_BUCKET}.files"].find_one({"filename": file_id}, {"_id": 1}) is not None


def _put_mongo(file_id: str, data: bytes) -> None:
    """PDF 存进 MongoDB（已有就不再存）。用 SHA-256 作文件名、库自动生成 _id：两个后端同时存同一个文件
    最多多一份相同的，不会互相覆盖或删掉对方写了一半的数据。"""
    if not _in_mongo(file_id):
        _bucket().upload_from_stream(file_id, data, metadata={"sha256": file_id})
    db[FILES].update_one({"_id": file_id}, {"$set": {"inMongo": True}})


def _write_cache(file_id: str, data: bytes) -> Path:
    path = file_path(file_id)
    FILE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
    tmp.write_bytes(data)
    try:
        os.replace(tmp, path)
    except OSError:
        # Windows 上别的请求正打开着同一个缓存文件时不能替换；内容相同（文件名就是 SHA-256），用已有的即可
        tmp.unlink(missing_ok=True)
        if not path.is_file():
            raise
    return path


def pdf_path(file_id: str) -> Optional[Path]:
    """PDF 在本机的路径：缓存里有直接用，没有就从 MongoDB 取回写进缓存；库里也没有返回 None。"""
    path = file_path(file_id)
    if path.is_file():
        return path
    try:
        data = _bucket().open_download_stream_by_name(file_id).read()
    except gridfs.errors.NoFile:
        return None
    if hashlib.sha256(data).hexdigest() != file_id:
        logger.error(f"7501 核对：MongoDB 里的 PDF 内容与文件 ID 不符 {file_id}")
        return None
    return _write_cache(file_id, data)


def sync_pdfs_to_mongo(source_dir: Optional[Path] = None, token: Optional[str] = None) -> Dict[str, Any]:
    """把还没存进 MongoDB 的 PDF 从硬盘存进去（升级前下载的 PDF 只在当时那个后端目录里）。
    每次运行开始时自动做一遍；PDF 在别的目录时运行 python -m app.sop7501.migrate_pdfs --dir <目录>。"""
    folder = Path(source_dir) if source_dir else FILE_DIR
    uploaded, missing, bad = 0, [], []
    for doc in db[FILES].find({"inMongo": {"$ne": True}}, {"name": 1, "excluded": 1}):
        fid = doc["_id"]
        if _in_mongo(fid):  # 别的后端已经存过
            db[FILES].update_one({"_id": fid}, {"$set": {"inMongo": True}})
            continue
        path = folder / f"{fid}.pdf"
        if not path.is_file():
            if not doc.get("excluded"):  # 作废的文件找不到不算问题（作废就是找不回来时的处理办法）
                missing.append(doc.get("name") or fid)
            continue
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != fid:
            bad.append(doc.get("name") or fid)
            continue
        _put_mongo(fid, data)
        uploaded += 1
        if token and uploaded % 50 == 0:
            _touch_lock(token)
    return {
        "uploaded": uploaded,
        "missing": len(missing),
        "missingFiles": missing[:MAX_LOGGED],
        "bad": bad[:MAX_LOGGED],
    }


_indexes_ready = False


def ensure_indexes() -> None:
    global _indexes_ready
    if _indexes_ready:
        return
    db[TAX_ROWS].create_index([("receivedDate", DESCENDING), ("entryNumber", ASCENDING)])
    db[TAX_ROWS].create_index("gen")
    db[BILL_ROWS].create_index([("chainDate", DESCENDING), ("baseNo", DESCENDING), ("entryNumber", ASCENDING), ("chainSeq", ASCENDING)])
    db[BILL_ROWS].create_index("checkResult")
    db[BILL_ROWS].create_index("gen")
    db[FILES].create_index("parserVersion")
    db[RUNS].create_index([("startedAt", DESCENDING)])
    _indexes_ready = True


# ---------------------------------------------------------------- 运行锁


def _acquire_lock(token: str) -> bool:
    now = _now()
    try:
        db[STATE].find_one_and_update(
            {"_id": "lock", "$or": [{"owner": None}, {"expiresAt": {"$lt": now}}]},
            {"$set": {"owner": token, "acquiredAt": now, "expiresAt": now + LOCK_TTL}},
            upsert=True,
        )
        return True
    except DuplicateKeyError:
        # 锁文档存在且未过期：已有运行在进行
        return False


def _touch_lock(token: str) -> None:
    res = db[STATE].update_one({"_id": "lock", "owner": token}, {"$set": {"expiresAt": _now() + LOCK_TTL}})
    if not res.matched_count:
        logger.warning("7501 核对：运行锁已失效（可能超时被其他运行接管）")


def _release_lock(token: str) -> None:
    db[STATE].update_one({"_id": "lock", "owner": token}, {"$set": {"owner": None, "expiresAt": None}})


def lock_status() -> Dict[str, Any]:
    lock = db[STATE].find_one({"_id": "lock"}) or {}
    exp = _aware(lock.get("expiresAt"))
    running = bool(lock.get("owner")) and exp is not None and exp > _now()
    return {"running": running, "since": iso(lock.get("acquiredAt")) if running else None}


def _request_rerun() -> None:
    db[STATE].update_one({"_id": "state"}, {"$set": {"rerunRequested": True}}, upsert=True)


def _take_rerun_request() -> bool:
    return bool(db[STATE].find_one_and_update(
        {"_id": "state", "rerunRequested": True}, {"$set": {"rerunRequested": False}}
    ))


# ---------------------------------------------------------------- 文件


def store_pdf(
    data: bytes,
    name: str,
    source: str,
    email_ref: Optional[Dict[str, Any]] = None,
    uploaded_by: Optional[str] = None,
) -> Tuple[str, bool]:
    """保存 PDF，返回 (文件ID, 是否新文件)。内容相同的文件只存一份，再次出现时只补记来源邮件。"""
    fid = hashlib.sha256(data).hexdigest()
    if not file_path(fid).is_file():
        _write_cache(fid, data)
    _put_mongo(fid, data)
    doc = {
        "_id": fid,
        "name": name,
        "size": len(data),
        "source": source,
        "emails": [email_ref] if email_ref else [],
        "uploadedBy": uploaded_by,
        "createdAt": _now(),
        "kind": "pending",
        "parserVersion": 0,
        "inMongo": True,
    }
    try:
        db[FILES].insert_one(doc)
        return fid, True
    except DuplicateKeyError:
        pass
    if email_ref:
        # 原来是手动上传的（没有来源邮件）：补上邮件后要按邮件日期和运单号重新识别
        res = db[FILES].update_one(
            {"_id": fid, "emails": {"$size": 0}},
            {"$push": {"emails": email_ref}, "$set": {"parserVersion": 0}},
        )
        if not res.matched_count:
            db[FILES].update_one({"_id": fid, "emails.key": {"$ne": email_ref["key"]}}, {"$push": {"emails": email_ref}})
    return fid, False


def _filter_fields(cls, d: Dict[str, Any]) -> Dict[str, Any]:
    names = {f.name for f in fields(cls)}
    return {k: v for k, v in d.items() if k in names}


def _load_parsed(cls, docs: List[Dict[str, Any]], key: str) -> list:
    """把库里的识别结果还原成 dataclass。旧版本的结果缺字段时跳过那一条并记日志，不让整次核对失败。"""
    out = []
    for doc in docs:
        for d in doc.get(key) or []:
            try:
                out.append(cls(**_filter_fields(cls, d)))
            except TypeError as e:
                logger.warning(f"7501 核对：{doc.get('name')} 的识别结果（版本 {doc.get('parserVersion')}）无法使用，跳过：{e}")
    return out


def _items(records: List[Dict[str, Any]], invoices: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """识别结果的简要内容（页面上显示用）。"""
    if invoices:
        return [
            {"invoiceNo": i.get("invoice_no"), "entryNumber": i.get("entry_number"),
             "customsDutyAndFees": i.get("customs_duty_and_fees"), "total": i.get("total")}
            for i in invoices
        ]
    return [
        {"entryNumber": r.get("entry_number"), "awb": r.get("awb_core"), "total": r.get("total"), "isDraft": r.get("is_draft")}
        for r in records
    ]


def file_summary(doc: Dict[str, Any]) -> Dict[str, Any]:
    """已识别文件的摘要，格式与 parse_stored_file 的返回值相同。"""
    out = {"fileId": doc["_id"], "name": doc.get("name"), "kind": doc.get("kind")}
    if doc.get("parseError"):
        out["error"] = doc["parseError"]
    items = _items(doc.get("records") or [], doc.get("invoices") or [])
    if items:
        out["items"] = items
    return out


def parse_stored_file(doc: Dict[str, Any]) -> Dict[str, Any]:
    """识别一个已保存的 PDF，结果写回 sop7501_files，返回识别摘要。"""
    fid = doc["_id"]
    path = pdf_path(fid)
    emails = sorted(doc.get("emails") or [], key=lambda e: e.get("receivedAt") or datetime.max)
    first = emails[0] if emails else {}
    received = first.get("receivedAt")
    mbl = first.get("mbl") or extract_mbl_from_filename(doc.get("name") or "")
    summary: Dict[str, Any] = {"fileId": fid, "name": doc.get("name")}
    if path is None:
        # 库里和本机都没有（升级前下载、还没存进库的 PDF 不在这个后端目录）：不改原识别结果和版本号，
        # 下次运行再试；在存有 PDF 的目录运行 migrate_pdfs 或重新上传同一个 PDF 会把文件补回来
        msg = f"PDF 不在 MongoDB，也不在本后端的文件目录：{file_path(fid)}"
        logger.warning(f"7501 核对：{msg}（{doc.get('name')}），保留原识别结果，下次运行再试")
        db[FILES].update_one({"_id": fid}, {"$set": {"parseError": msg, "fileMissing": True}})
        summary.update(kind="error", missing=not doc.get("excluded"), error=f"{msg}（保留原识别结果，下次运行再试；可重新上传该 PDF）")
        return summary
    try:
        recs, invs, kind = parse_pdf_file(str(path), override_received_date=received, override_mbl=mbl or None)
        # 识别时用的是 <SHA-256>.pdf，换回页面显示的文件名（核对说明、附件名都用它）
        for r in [*recs, *invs]:
            r.filename = doc.get("name") or r.filename
            r.source_path = fid
        update = {
            "kind": kind,
            "records": [asdict(r) for r in recs],
            "invoices": [asdict(i) for i in invs],
            "parseError": None,
            "parseAttempts": 0,
            "fileMissing": False,
            "parserVersion": PARSER_VERSION,
            "parsedAt": _now(),
        }
        summary.update(kind=kind)
        items = _items(update["records"], update["invoices"])
        if items:
            summary["items"] = items
    except Exception as e:  # noqa: BLE001
        attempts = int(doc.get("parseAttempts") or 0) + 1
        logger.warning(f"7501 核对：识别 PDF 失败（第 {attempts} 次）{doc.get('name')}: {e}")
        update = {"parseError": str(e)[:500], "parseAttempts": attempts, "fileMissing": False}
        if attempts >= MAX_PARSE_ATTEMPTS:
            # 连续多次失败（PDF 本身有问题）：记为识别失败，不再自动重试
            update.update(kind="error", records=[], invoices=[], parserVersion=PARSER_VERSION, parsedAt=_now())
            summary.update(kind="error", error=f"{str(e)[:400]}（已尝试 {attempts} 次，不再自动重试；可重新上传）")
        else:
            # 未到次数：不改原识别结果和版本号，下次运行再试
            summary.update(kind="error", error=f"{str(e)[:400]}（第 {attempts} 次，下次运行再试）")
    db[FILES].update_one({"_id": fid}, {"$set": update})
    return summary


def _parse_pending(token: Optional[str]) -> Dict[str, Any]:
    parsed: List[Dict[str, Any]] = []
    for doc in db[FILES].find({"parserVersion": {"$lt": PARSER_VERSION}}).sort("createdAt", ASCENDING):
        parsed.append(parse_stored_file(doc))
        if token:
            _touch_lock(token)
    return {
        "count": len(parsed),
        "missing": sum(1 for p in parsed if p.get("missing")),
        "failed": [p for p in parsed if p.get("kind") == "error"][:MAX_LOGGED],
        "unknown": [p["name"] for p in parsed if p.get("kind") == "unknown"][:MAX_LOGGED],
        "files": [p for p in parsed if p.get("kind") in ("7501", "invoice")][:MAX_LOGGED],
    }


# ---------------------------------------------------------------- 邮件


def _mark_retry(h: mailbox.MailHeader, kind: str, uidvalidity: Optional[str], run_id: str,
                final_status: str, reason: str, file_ids: Optional[List[str]] = None) -> int:
    """邮件处理出错：记为待重试（下次运行按 UID 再读），连续 MAX_PDF_ATTEMPTS 次后记为 final_status 不再重试。"""
    prev = db[EMAILS].find_one({"_id": h.key}, {"attempts": 1, "files": 1}) or {}
    attempts = int(prev.get("attempts") or 0) + 1
    db[EMAILS].update_one(
        {"_id": h.key},
        {"$set": {
            "kind": kind, "subject": h.subject, "from": h.from_addr, "receivedAt": h.received_at,
            "uid": h.uid.decode(), "uidValidity": uidvalidity, "runId": run_id, "processedAt": _now(),
            "status": "retry" if attempts < MAX_PDF_ATTEMPTS else final_status, "attempts": attempts, "error": reason,
            "files": list(dict.fromkeys([*(prev.get("files") or []), *(file_ids or [])])),
        }},
        upsert=True,
    )
    return attempts


def _process_email(mb: "mailbox.Mailbox", h: mailbox.MailHeader, kind: str, run_id: str, stats: Dict[str, Any]) -> None:
    """下载一封合格邮件，保存其中的 PDF 附件，并记为已处理。"""
    msg = mb.fetch_message(h.uid)
    if msg is None:
        # 读邮件头之后被删除或移走了，不记为已处理
        stats["gone"] += 1
        return
    body = mailbox.extract_email_body(msg)
    files, bad = [], []
    for att in mailbox.pdf_attachments(msg):
        if not mailbox.looks_like_pdf(att.payload):
            bad.append(att.original_name)
            continue
        mbl = mailbox.extract_mbl_for_sop(h.subject, body, att.original_name)
        name = (
            mailbox.build_sop_attachment_name(mbl, att.original_name)
            if kind == "7501" else mailbox.safe_filename(att.original_name)
        )
        ref = {
            "key": h.key, "kind": kind, "subject": h.subject, "from": h.from_addr,
            "receivedAt": h.received_at, "mbl": mbl, "originalName": att.original_name,
        }
        fid, created = store_pdf(att.payload, name, "email", email_ref=ref)
        files.append({"fileId": fid, "name": name, "new": created})
        stats["savedFiles"] += 1
        stats["newFiles"] += int(created)
    if bad:
        # 附件内容不是 PDF（多为下载出错）：之后的运行再试，最多 MAX_PDF_ATTEMPTS 次
        attempts = _mark_retry(h, kind, mb.uidvalidity, run_id, "bad_pdf", "附件内容不是 PDF", [f["fileId"] for f in files])
        stats["badPdf"].append({"subject": h.subject, "files": bad, "attempts": attempts})
    else:
        db[EMAILS].update_one(
            {"_id": h.key},
            {"$set": {
                "kind": kind, "subject": h.subject, "from": h.from_addr, "receivedAt": h.received_at,
                "uid": h.uid.decode(), "uidValidity": mb.uidvalidity, "runId": run_id, "processedAt": _now(),
                "status": "saved" if files else "no_pdf", "files": [f["fileId"] for f in files], "error": None,
            }},
            upsert=True,
        )
    if len(stats["emails"]) < MAX_LOGGED:
        stats["emails"].append({
            "subject": h.subject, "from": h.from_addr, "receivedAt": _local_time(h.received_at),
            "kind": kind, "files": files, "badFiles": bad,
        })


def _fetch_mail(cfg: mailbox.MailConfig, run_id: str, token: str) -> Dict[str, Any]:
    started = _now()
    state = db[STATE].find_one({"_id": "state"}) or {}
    stats: Dict[str, Any] = {
        "mode": "", "since": None, "afterUid": None, "scanned": 0, "matched": 0,
        "savedFiles": 0, "newFiles": 0, "badPdf": [], "failedEmails": [], "rejected": [], "rejectedOther": 0,
        "gone": 0, "emails": [],
    }
    with mailbox.Mailbox(cfg) as mb:
        # 同一个收件箱（UIDVALIDITY 不变）只读上次之后的新邮件；第一次或收件箱重建后按日期往回搜。
        # 过滤规则升级后（MAIL_FILTER_VERSION）按 BACKFILL_DAYS 重扫一遍，之前被拦截的邮件重新判断
        prev_max = int(state.get("mailMaxUid") or 0) if state.get("mailUidValidity") == mb.uidvalidity else 0
        rescan = int(state.get("mailFilterVersion") or 1) < MAIL_FILTER_VERSION
        today = datetime.now().date()
        if prev_max and not rescan:
            stats.update(mode="incremental", afterUid=prev_max)
            uids = mb.search_after_uid(prev_max)
        else:
            last_ok = _aware(state.get("mailOkAt"))
            if last_ok and not rescan:
                since = last_ok.astimezone().date() - timedelta(days=OVERLAP_DAYS)
            else:
                since = today - timedelta(days=BACKFILL_DAYS)
            stats.update(mode="rescan" if (rescan and last_ok) else "since", since=since.isoformat())
            uids = mb.search_since(since)
        new_max = max([prev_max, *(int(u) for u in uids)])
        # 上次附件下载出错、等待重试的邮件
        in_batch = set(uids)
        retry = [
            d["uid"].encode() for d in db[EMAILS].find({"status": "retry", "uidValidity": mb.uidvalidity}, {"uid": 1})
            if d.get("uid") and d["uid"].encode() not in in_batch
        ]
        # 第一次往回补抓时邮件很多（30 天约 1 万封，读邮件头约 5 分钟），边读边续锁
        headers: List[mailbox.MailHeader] = []
        for h in mb.headers(uids + retry):
            headers.append(h)
            if len(headers) % mailbox.HEADER_BATCH == 0:
                _touch_lock(token)
        stats["scanned"] = len(headers)
        keys = list({h.key for h in headers})
        # 等待重试的邮件不算处理过；重扫时被拦截过的邮件也重新判断
        redo = ["retry", "rejected"] if rescan else ["retry"]
        known = {
            d["_id"] for d in db[EMAILS].find({"_id": {"$in": keys}, "status": {"$nin": redo}}, {"_id": 1})
        } if keys else set()

        matched: List[Tuple[mailbox.MailHeader, str]] = []
        seen = set(known)
        for h in headers:
            if h.key in seen:
                continue
            seen.add(h.key)
            kind, reason = mailbox.evaluate_sop_email_filter(h.from_addr, h.subject, cfg)
            if kind:
                matched.append((h, kind))
            elif mailbox.is_near_miss(h.from_addr, h.subject):
                item = {"subject": h.subject, "from": h.from_addr, "reason": reason}
                res = db[EMAILS].update_one(
                    {"_id": h.key},
                    {"$setOnInsert": {
                        **item, "receivedAt": h.received_at, "status": "rejected", "runId": run_id, "processedAt": _now(),
                    }},
                    upsert=True,
                )
                # 重扫时以前拦截过的不再重复列出
                if res.upserted_id is not None and len(stats["rejected"]) < MAX_LOGGED:
                    stats["rejected"].append({**item, "receivedAt": _local_time(h.received_at)})
            else:
                stats["rejectedOther"] += 1
        stats["matched"] = len(matched)

        # 先处理较早的邮件，同一 PDF 的「收到日期」取最早那封
        matched.sort(key=lambda m: m[0].received_at or datetime.max)
        for h, kind in matched:
            try:
                _process_email(mb, h, kind, run_id, stats)
            except (imaplib.IMAP4.abort, OSError):
                # 与邮箱的连接断了：本次抓取失败，下次运行从上次的位置重新读
                raise
            except Exception as e:  # noqa: BLE001
                # 只是这一封读取或处理出错（如邮箱对这封返回 NO/BAD）：记下待重试，继续处理后面的邮件，
                # 不让一封坏邮件卡住之后所有邮件
                logger.warning(f"7501 核对：处理邮件出错 {h.subject}: {traceback.format_exc()}")
                attempts = _mark_retry(h, kind, mb.uidvalidity, run_id, "fetch_failed", f"读取或处理出错：{e}"[:500])
                if len(stats["failedEmails"]) < MAX_LOGGED:
                    stats["failedEmails"].append({
                        "subject": h.subject, "receivedAt": _local_time(h.received_at),
                        "error": str(e)[:300], "attempts": attempts,
                    })
            _touch_lock(token)
    db[STATE].update_one(
        {"_id": "state"},
        {"$set": {
            "mailOkAt": started, "mailMaxUid": new_max, "mailUidValidity": mb.uidvalidity,
            "mailFilterVersion": MAIL_FILTER_VERSION,
        }},
        upsert=True,
    )
    return stats


# ---------------------------------------------------------------- 核对、写入登记表


def _camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(w.capitalize() for w in rest)


def _tax_doc(tr: TaxRegisterRow, created: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "awb": tr.awb,
        "receivedDate": _day(tr.received_date),
        "transportMode": tr.transport_mode,
        "attachmentName": tr.attachment_name,
        "fileId": tr.file_id,
        "entryNumber": tr.entry_number,
        "portCode": tr.port_code,
        "blOrAwb": tr.bl_or_awb,
        "ior": tr.ior,
        "importDate": _day(tr.import_date),
        "declarantDate": _day(tr.declarant_date),
        "total": tr.total,
        "duty": tr.duty,
        "tax": tr.tax,
        "other": tr.other,
        "recordDate": _local_day(created.get(tr.file_id)) or _local_day(_now()),
        "reference": tr.reference,
        "verification": tr.verification,
        "extraLinesOver5": tr.extra_lines_over_5,
        "hasVersionConflict": tr.has_version_conflict,
        "isDraft": tr.is_draft,
        "lineCount": tr.line_count,
        "versionStatus": tr.version_status,
    }


def _bill_doc(br: BillRegisterRow, inv_dates: Dict[Tuple[str, str], Optional[datetime]], created: Dict[str, Any]) -> Dict[str, Any]:
    service = round(br.customs_clearance + (br.exam_handling or 0.0) + br.other_service_fees, 2)
    return {
        "checkResult": br.check_result,
        "mawb": br.mawb,
        "entryNumber": br.entry_number,
        "invoiceNo": br.invoice_no,
        "mpf": br.mpf,
        "hmf": br.hmf,
        "cottonFee": br.cotton_fee,
        "duty": br.duty,
        "tax": br.tax,
        "customsClearance": br.customs_clearance,
        "customsDutyAndFees": br.customs_duty_and_fees,
        "total": br.total,
        "invoiceDateRaw": br.invoice_date_raw,
        "invoiceDate": _day(inv_dates.get((br.file_id, br.invoice_no))),
        "attachmentName": br.attachment_name,
        "fileId": br.file_id,
        "laceyAct": br.lacey_act,
        "tscaFee": br.tsca_fee,
        "fdaFee": br.fda_fee,
        "examHandling": br.exam_handling,
        "diffNote": br.diff_note,
        "inquiryDraft": br.inquiry_draft,
        "extraLinesBilled": br.extra_lines_billed,
        "otherServiceFees": br.other_service_fees,
        "serviceFees": service,
        "recordDate": _local_day(created.get(br.file_id)) or _local_day(_now()),
        # 同一申报号 + Entry 的原账单、贷项、补开为一组（SOP 第 3 步），组内核对结果相同
        "baseNo": br.base_no,
        "docType": br.doc_type,
        "docRole": br.doc_role,
        "chainKey": f"{br.base_no}|{br.entry_number}",
        "chainSeq": br.chain_seq,
        "chainSize": br.chain_size,
        "chainNetGov": br.chain_net_gov,
        "chainNetService": br.chain_net_service,
        "chainNetDuty": br.chain_net_duty,
        "chainNetTax": br.chain_net_tax,
        "chainNetOther": br.chain_net_other,
        "comparedWith7501": br.compared_with_7501,
        "chainNote": br.chain_note,
        "docNote": br.doc_note,
        "chainNet": {_camel(k): v for k, v in br.chain_net.items()},
        "isChainHead": br.is_chain_head,
    }


def _replace_rows(collection: str, rows: List[Tuple[str, Dict[str, Any]]]) -> None:
    """按主键整行替换，然后删掉本次没有生成的旧行（过程中页面读到的始终是完整的表）。"""
    gen = uuid.uuid4().hex
    ops = [ReplaceOne({"_id": key}, {**doc, "gen": gen}, upsert=True) for key, doc in rows]
    for start in range(0, len(ops), 500):
        db[collection].bulk_write(ops[start:start + 500], ordered=False)
    db[collection].delete_many({"gen": {"$ne": gen}})


def _unique_keys(keys: List[str]) -> List[str]:
    seen: Dict[str, int] = {}
    out = []
    for k in keys:
        n = seen.get(k, 0)
        seen[k] = n + 1
        out.append(k if n == 0 else f"{k}#{n + 1}")
    return out


def _kpis(tax_docs: List[Dict[str, Any]], bill_docs: List[Dict[str, Any]], report, files: Dict[str, int]) -> Dict[str, Any]:
    entries: Dict[str, Dict[str, Any]] = {}
    for t in tax_docs:
        if t.get("versionStatus") != "superseded":
            entries.setdefault(t["entryNumber"], t)
    # 「已确认」：无多版本冲突、不是草稿，且 A/G 核号通过（Verification = OK）
    confirmed = [
        t for t in entries.values() if not t["hasVersionConflict"] and not t["isDraft"] and t["verification"] == "OK"
    ]
    # 账单按组（同一申报号 + Entry）计数；金额取每组的净额（贷项为负、同号旧份不计），不重复计入原金额
    chains: Dict[str, List[Dict[str, Any]]] = {}
    for b in bill_docs:
        chains.setdefault(b["chainKey"], []).append(b)
    groups = {r: [c for c in chains.values() if c[0]["checkResult"] == r] for r in ("✓", "待核", "❌")}

    def gov(cs: List[List[Dict[str, Any]]]) -> float:
        return round(sum(c[0]["chainNetGov"] for c in cs), 2)

    def open_(cs: List[List[Dict[str, Any]]]) -> List[List[Dict[str, Any]]]:
        return [c for c in cs if not c[0].get("resolved")]
    return {
        "taxRows": len(tax_docs),
        "entries": len(entries),
        "confirmedEntries": len(confirmed),
        "conflictEntries": sum(1 for t in entries.values() if t["hasVersionConflict"]),
        "draftEntries": sum(1 for t in entries.values() if t["isDraft"] and not t["hasVersionConflict"]),
        "unverifiedEntries": sum(
            1 for t in entries.values() if not t["hasVersionConflict"] and not t["isDraft"] and t["verification"] != "OK"
        ),
        "taxPending": sum(1 for t in tax_docs if t["verification"] != "OK"),
        "confirmedTotal": round(sum(t["total"] for t in confirmed), 2),
        "confirmedDuty": round(sum(t["duty"] for t in confirmed), 2),
        "confirmedOther": round(sum(t["other"] for t in confirmed), 2),
        "billRows": len(bill_docs),
        "billChains": len(chains),
        "billOk": len(groups["✓"]),
        "billPending": len(groups["待核"]),
        "billError": len(groups["❌"]),
        "govOk": gov(groups["✓"]),
        "govHold": gov(groups["待核"] + groups["❌"]),
        "govPending": gov(groups["待核"]),
        "govError": gov(groups["❌"]),
        # 未结案（人工结案的不算）的笔数和政府税费
        "billPendingOpen": len(open_(groups["待核"])),
        "billErrorOpen": len(open_(groups["❌"])),
        "govPendingOpen": gov(open_(groups["待核"])),
        "govErrorOpen": gov(open_(groups["❌"])),
        "confirmedVersions": sum(1 for t in tax_docs if t.get("versionStatus") == "accepted"),
        "serviceFees": round(sum(c[0]["chainNetService"] for c in chains.values()), 2),
        "mergedDuplicate7501": report.skipped_duplicate_7501,
        "skippedDuplicateInvoices": report.skipped_duplicate_invoices,
        "files": files,
    }


def chain_fingerprint(rows: List[Dict[str, Any]]) -> str:
    """一组账单当前的核对状态（结果、净额、单据、差异说明）。结案时记下，之后数据变化（来了新 7501、
    新贷项等）指纹就会变，结案自动失效，需要重新确认。"""
    rows = sorted(rows, key=lambda r: r.get("chainSeq") or 0)
    head = rows[-1] if rows else {}
    raw = json.dumps(
        [head.get("checkResult"), head.get("chainNetGov"), [r.get("invoiceNo") for r in rows], head.get("diffNote")],
        ensure_ascii=False,
    )
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


def _apply_resolutions(bill_docs: List[Dict[str, Any]]) -> None:
    """把人工结案套到账单行上（不改系统核对结果，另加结案标记）。"""
    reviews = {d["chainKey"]: d for d in db[REVIEWS].find({"type": "bill", "active": True})}
    chains: Dict[str, List[Dict[str, Any]]] = {}
    for b in bill_docs:
        chains.setdefault(b["chainKey"], []).append(b)
    for key, rows in chains.items():
        rv = reviews.get(key)
        valid = bool(rv) and rows[0]["checkResult"] != "✓" and rv.get("fingerprint") == chain_fingerprint(rows)
        for b in rows:
            b["resolved"] = valid
            b["resolutionStale"] = bool(rv) and not valid and rows[0]["checkResult"] != "✓"
            b["resolution"] = (
                {"note": rv.get("note"), "by": rv.get("by"), "at": iso(rv.get("at"))} if rv else None
            )


def rebuild() -> Dict[str, Any]:
    """用库里全部已识别的 PDF 重新核对，写入两张登记表和当前核对说明。"""
    ensure_indexes()
    # 作废的文件不参与登记和核对（不物理删除，可在运行记录页恢复）
    # 本次没能按新版本重新识别的文件（PDF 不在、暂时识别失败）沿用上次的识别结果，不能当成没有这个文件，
    # 否则在缺 PDF 的部署目录里跑一次核对就会把登记表清空；从没识别过的（pending）没有结果，不参与
    docs = list(db[FILES].find(
        {"kind": {"$ne": "pending"}, "excluded": {"$ne": True}},
        {"records": 1, "invoices": 1, "kind": 1, "name": 1, "createdAt": 1, "source": 1, "emails.kind": 1},
    ).sort("createdAt", ASCENDING))
    excluded_names = [d["name"] for d in db[FILES].find({"excluded": True}, {"name": 1})]
    # SOP 第 1 步：税单只认 chb.sea 发的 TLL Entry Document 邮件（或手动上传的）；
    # 附在账单等其他邮件里的 7501 不登记
    tax_docs_ok = [
        doc for doc in docs
        if doc.get("records") and (doc.get("source") == "upload" or any(e.get("kind") == "7501" for e in doc.get("emails") or []))
    ]
    ok_ids = {doc["_id"] for doc in tax_docs_ok}
    ignored_7501 = [doc["name"] for doc in docs if doc.get("records") and doc["_id"] not in ok_ids]
    recs = _load_parsed(Parsed7501, tax_docs_ok, "records")
    invs = _load_parsed(ParsedInvoice, docs, "invoices")
    skipped = [doc["name"] for doc in docs if doc.get("kind") in ("unknown", "error")]
    created = {doc["_id"]: doc.get("createdAt") for doc in docs}
    inv_dates = {(i.sha256, i.invoice_no): i.invoice_date for i in invs}

    # 确认时间（Mongo 里是 UTC）转成服务器本地时间，写进 Reference 说明
    confirmed = {
        d["entryNumber"]: {**d, "at": _aware(d.get("at")).astimezone() if d.get("at") else None}
        for d in db[REVIEWS].find({"type": "version", "active": True})
    }
    report = reconcile_all(recs, invs, skipped_other_pdfs=skipped, confirmed_versions=confirmed)
    report.audit_events.extend(
        AuditEvent("文件已作废", name, "不参与核对", "使用方作废的 PDF（可在运行记录页恢复）") for name in excluded_names
    )
    report.audit_events.extend(
        AuditEvent("7501来源不符", name, "未登记", "附在账单等邮件里的 7501；SOP 只认 chb.sea 发的 TLL Entry Document 邮件或手动上传")
        for name in ignored_7501
    )

    tax_docs = [_tax_doc(tr, created) for tr in report.tax_rows]
    tax_keys = _unique_keys([f"{t['fileId']}:{t['entryNumber']}" for t in tax_docs])
    bill_docs = [_bill_doc(br, inv_dates, created) for br in report.bill_rows]
    chain_dates: Dict[str, str] = {}
    for b in bill_docs:
        chain_dates[b["chainKey"]] = max(chain_dates.get(b["chainKey"]) or "", b["recordDate"] or "")
    for b in bill_docs:
        b["chainDate"] = chain_dates[b["chainKey"]]
    _apply_resolutions(bill_docs)
    bill_keys = _unique_keys([f"{b['fileId']}:{b['invoiceNo']}:{b['entryNumber']}" for b in bill_docs])
    _replace_rows(TAX_ROWS, list(zip(tax_keys, tax_docs)))
    _replace_rows(BILL_ROWS, list(zip(bill_keys, bill_docs)))

    files = {"total": len(docs), "7501": 0, "invoice": 0, "unknown": 0, "error": 0}
    for doc in docs:
        k = doc.get("kind")
        if k in files:
            files[k] += 1
    kpis = _kpis(tax_docs, bill_docs, report, files)
    db[STATE].update_one(
        {"_id": "state"},
        {"$set": {
            "kpis": kpis,
            "conflictEntries": report.conflict_entries,
            "auditEvents": [asdict(e) for e in report.audit_events],
            "rebuiltAt": _now(),
        }},
        upsert=True,
    )
    return {
        "taxRows": len(tax_docs), "billRows": len(bill_docs),
        "billOk": kpis["billOk"], "billPending": kpis["billPending"], "billError": kpis["billError"],
        "conflictEntries": report.conflict_entries,
    }


# ---------------------------------------------------------------- 人工处理（结案、确认版本、作废文件）


class ReviewError(ValueError):
    """人工处理的参数或状态不对，提示给使用方。"""


NOTE_MAX = 500


def _history(action: str, user: str, note: str = "") -> Dict[str, Any]:
    return {"action": action, "note": note, "by": user, "at": _now()}


def _save_review(rid: str, doc: Dict[str, Any], label: str) -> None:
    db[REVIEWS].update_one(
        {"_id": rid}, {"$set": doc, "$push": {"history": _history(label, doc["by"], doc["note"])}}, upsert=True
    )


def _deactivate_review(rid: str, user: str, label: str) -> None:
    res = db[REVIEWS].update_one(
        {"_id": rid, "active": True}, {"$set": {"active": False}, "$push": {"history": _history(label, user)}}
    )
    if not res.matched_count:
        raise ReviewError("没有可撤销的记录，请刷新后再试")


def apply_review(
    action: str,
    user: str,
    chain_key: Optional[str] = None,
    entry_number: Optional[str] = None,
    file_id: Optional[str] = None,
    note: Optional[str] = None,
) -> Dict[str, Any]:
    """页面上的人工处理。保存后在后台重新核对（正在运行时，那次结束后自动再核对）。
    - resolve_bill / unresolve_bill：待核或 ❌ 的账单组结案（必须写说明），或撤销；
      结案不改系统核对结果，组内数据之后有变化时结案自动失效
    - confirm_version / unconfirm_version：多版本 7501 选定报关行确认的 ACE 接受版本，或撤销
    - exclude_file / restore_file：作废误传的 PDF（必须写原因，不物理删除），或恢复"""
    note = (note or "").strip()[:NOTE_MAX]
    now = _now()
    if action == "resolve_bill":
        if not note:
            raise ReviewError("请填写结案说明（报关行如何答复、PSC / 退补凭证等）")
        rows = list(db[BILL_ROWS].find({"chainKey": chain_key}))
        if not rows:
            raise ReviewError("找不到这组账单，请刷新后再试")
        if rows[0]["checkResult"] == "✓":
            raise ReviewError("核对一致的账单不需要结案")
        _save_review(f"bill:{chain_key}", {
            "type": "bill", "chainKey": chain_key, "active": True, "note": note, "by": user, "at": now,
            "fingerprint": chain_fingerprint(rows), "checkResult": rows[0]["checkResult"],
            "chainNetGov": rows[0].get("chainNetGov"),
        }, "结案")
    elif action == "unresolve_bill":
        _deactivate_review(f"bill:{chain_key}", user, "撤销结案")
    elif action == "confirm_version":
        if not note:
            raise ReviewError("请填写确认依据（报关行回复、PSC 等）")
        row = db[TAX_ROWS].find_one({"entryNumber": entry_number, "fileId": file_id})
        if not row:
            raise ReviewError("找不到这份 7501，请刷新后再试")
        if not (row.get("hasVersionConflict") or row.get("versionStatus")):
            raise ReviewError("该 Entry 没有多版本冲突，不需要确认版本")
        _save_review(f"version:{entry_number}", {
            "type": "version", "entryNumber": entry_number, "fileId": file_id, "total": row.get("total"),
            "active": True, "note": note, "by": user, "at": now,
        }, "确认 ACE 版本")
    elif action == "unconfirm_version":
        _deactivate_review(f"version:{entry_number}", user, "撤销版本确认")
    elif action == "exclude_file":
        if not note:
            raise ReviewError("请填写作废原因")
        res = db[FILES].update_one(
            {"_id": file_id},
            {"$set": {"excluded": True, "excludedReason": note, "excludedBy": user, "excludedAt": now},
             "$push": {"history": _history("作废", user, note)}},
        )
        if not res.matched_count:
            raise ReviewError("文件不存在")
    elif action == "restore_file":
        res = db[FILES].update_one(
            {"_id": file_id, "excluded": True},
            {"$set": {"excluded": False}, "$unset": {"excludedReason": "", "excludedBy": "", "excludedAt": ""},
             "$push": {"history": _history("恢复", user)}},
        )
        if not res.matched_count:
            raise ReviewError("该文件没有被作废")
    else:
        raise ReviewError("未知操作")
    logger.info(f"7501 核对人工处理 {action} by {user}: {chain_key or entry_number or file_id} {note}")
    return {"ok": True, "rebuildStarted": start_run("review", user, fetch_email=False)}


# ---------------------------------------------------------------- 运行


# SOP 第 1 步「邮箱打不开就报告」：抓取失败时以 ALERT 级别记日志，由系统已有的报警邮件发出
# （main_mongo.py 里 ALERT 日志会发邮件给运维邮箱）；持续失败时每 24 小时提醒一次，恢复时再通知一次
ALERT_REPEAT = timedelta(hours=24)


def _alert(message: str) -> None:
    """以 ALERT 级别记日志。这个级别由 main_mongo.py 启动时定义（并发到运维邮箱），这里不能在导入时抢先定义：
    loguru 不允许重复定义级别，main_mongo.py 再定义时会启动失败。单独运行（脚本、测试）没有这个级别时才补上。"""
    try:
        logger.level("ALERT")
    except ValueError:
        logger.level("ALERT", no=35, color="<red>")
    logger.log("ALERT", message)


def _note_mail_result(error: Optional[str]) -> None:
    state = db[STATE].find_one({"_id": "state"}, {"mailFailingSince": 1, "mailAlertedAt": 1}) or {}
    now = _now()
    if error:
        since = _aware(state.get("mailFailingSince")) or now
        last = _aware(state.get("mailAlertedAt"))
        update: Dict[str, Any] = {"mailFailingSince": since, "mailLastError": error[:500]}
        if last is None or now - last >= ALERT_REPEAT:
            _alert(
                f"7501 税单核对：customs 邮箱抓取失败（自 {since.astimezone():%Y-%m-%d %H:%M} 起），错误：{error}。"
                "按 SOP 不换邮箱、不猜数据，请检查邮箱授权码（SOP7501_IMAP_PASS）或网络。",
            )
            update["mailAlertedAt"] = now
        db[STATE].update_one({"_id": "state"}, {"$set": update}, upsert=True)
    elif state.get("mailFailingSince"):
        _alert("7501 税单核对：customs 邮箱已恢复正常抓取")
        db[STATE].update_one(
            {"_id": "state"}, {"$unset": {"mailFailingSince": "", "mailAlertedAt": "", "mailLastError": ""}}
        )


# 本进程正在进行的运行（后端关闭时据此标记中断并释放锁）
_current: Dict[str, Optional[str]] = {"token": None, "run_id": None}
INTERRUPTED_MSG = "运行中断（后端重启或进程退出），未完成的部分会在下一次运行中继续"


def _execute(token: str, trigger: str, user: Optional[str], fetch_email: bool) -> str:
    run_id = uuid.uuid4().hex
    db[RUNS].insert_one({"_id": run_id, "trigger": trigger, "user": user, "status": "running", "startedAt": _now()})
    _current["run_id"] = run_id
    # 持有运行锁时不可能有别的运行在进行：之前进程被强行结束留下的「运行中」记录改为已中断
    db[RUNS].update_many(
        {"status": "running", "_id": {"$ne": run_id}},
        {"$set": {"status": "interrupted", "error": INTERRUPTED_MSG, "finishedAt": _now()}},
    )
    result: Dict[str, Any] = {}
    errors: List[str] = []
    seconds: Dict[str, float] = {}
    t0 = time.monotonic()
    if fetch_email:
        cfg = mailbox.config_from_env()
        if cfg is None:
            result["mail"] = {"skipped": "未配置邮箱账号（.env 中的 SOP7501_IMAP_USER / SOP7501_IMAP_PASS），本次只核对已有文件"}
        else:
            try:
                result["mail"] = _fetch_mail(cfg, run_id, token)
                mail_error = None
            except Exception as e:  # noqa: BLE001
                # SOP：邮箱打不开就报告，不换邮箱、不猜数据；已有文件照常识别和核对
                logger.error(f"7501 核对：抓取邮件失败 {traceback.format_exc()}")
                errors.append(f"抓取邮件失败：{e}")
                result["mail"] = {"error": str(e)[:500]}
                mail_error = str(e)
            try:
                _note_mail_result(mail_error)
            except Exception:  # noqa: BLE001
                logger.error(f"7501 核对：记录邮箱状态失败 {traceback.format_exc()}")
        seconds["mail"] = round(time.monotonic() - t0, 1)
    try:
        t1 = time.monotonic()
        result["store"] = sync_pdfs_to_mongo(token=token)
        seconds["store"] = round(time.monotonic() - t1, 1)
    except Exception as e:  # noqa: BLE001
        logger.error(f"7501 核对：PDF 存入 MongoDB 失败 {traceback.format_exc()}")
        errors.append(f"PDF 存入 MongoDB 失败：{e}")
    try:
        t1 = time.monotonic()
        result["parse"] = _parse_pending(token)
        seconds["parse"] = round(time.monotonic() - t1, 1)
        missing = max(result.get("store", {}).get("missing", 0), result["parse"]["missing"])
        if missing:
            # 升级前下载的 PDF 还只在原来那个后端目录里（库里的记录是共用的）
            errors.append(
                f"{missing} 个 PDF 不在 MongoDB，也不在本后端的文件目录 {FILE_DIR}，沿用上次的识别结果；"
                "请在存有这些 PDF 的后端目录运行一次 python -m app.sop7501.migrate_pdfs（或用 --dir 指定 PDF 所在目录）"
            )
        t1 = time.monotonic()
        result["rebuild"] = rebuild()
        seconds["rebuild"] = round(time.monotonic() - t1, 1)
    except Exception as e:  # noqa: BLE001
        logger.error(f"7501 核对：识别或核对失败 {traceback.format_exc()}")
        errors.append(f"识别或核对失败：{e}")
    status = "success" if not errors else ("error" if "rebuild" not in result else "partial")
    db[RUNS].update_one(
        {"_id": run_id},
        {"$set": {**result, "seconds": seconds, "status": status, "error": "；".join(errors) or None, "finishedAt": _now()}},
    )
    logger.info(f"7501 核对运行完成 trigger={trigger} status={status} {result.get('rebuild') or ''}")
    return run_id


def _run_locked(token: str, trigger: str, user: Optional[str], fetch_email: bool) -> None:
    _current["token"] = token
    try:
        _execute(token, trigger, user, fetch_email)
        # 运行期间有人上传了 PDF：再识别、核对一次（不再抓邮件）
        while _take_rerun_request():
            _execute(token, "upload", None, False)
    except Exception:  # noqa: BLE001
        logger.error(f"7501 核对运行出错 {traceback.format_exc()}")
    finally:
        _release_lock(token)
        if _current["token"] == token:
            _current.update(token=None, run_id=None)


def run_now(trigger: str, user: Optional[str] = None, fetch_email: bool = True) -> bool:
    """在当前线程运行；已有运行在进行时返回 False。"""
    token = uuid.uuid4().hex
    if not _acquire_lock(token):
        return False
    _run_locked(token, trigger, user, fetch_email)
    return True


def start_run(trigger: str, user: Optional[str] = None, fetch_email: bool = True) -> bool:
    """在后台线程运行，立即返回。已有运行在进行时返回 False（上传触发的会在那次运行结束后补跑）。"""
    token = uuid.uuid4().hex
    if not _acquire_lock(token):
        if not fetch_email:
            _request_rerun()
        return False
    threading.Thread(
        target=_run_locked, args=(token, trigger, user, fetch_email), name="sop7501-run", daemon=True
    ).start()
    return True


# ---------------------------------------------------------------- 定时任务

_stop = threading.Event()
_thread: Optional[threading.Thread] = None


def _claim_schedule_slot() -> bool:
    """多个后端进程时只有一个能领到本次定时运行。"""
    now = _now()
    try:
        db[STATE].find_one_and_update(
            {"_id": "schedule", "$or": [{"nextRunAt": None}, {"nextRunAt": {"$lte": now}}]},
            {"$set": {"nextRunAt": now + timedelta(minutes=INTERVAL_MINUTES), "claimedAt": now}},
            upsert=True,
        )
        return True
    except DuplicateKeyError:
        return False


def _loop() -> None:
    # 启动后等 1 分钟再开始，不拖慢后端启动
    if _stop.wait(60):
        return
    while not _stop.is_set():
        try:
            if _claim_schedule_slot():
                run_now("schedule")
        except Exception:  # noqa: BLE001
            logger.error(f"7501 核对定时任务出错 {traceback.format_exc()}")
        _stop.wait(60)


def scheduler_enabled() -> bool:
    return not SCHEDULER_DISABLED and mailbox.config_from_env() is not None


def start_scheduler() -> None:
    """后端启动时调用。未配置邮箱或 SOP7501_SCHEDULER=0 时不启动。"""
    global _thread
    if not scheduler_enabled():
        logger.info("7501 核对：未配置邮箱账号或已关闭定时任务，不启动定时抓取")
        return
    if _thread and _thread.is_alive():
        return
    try:
        ensure_indexes()
    except Exception:  # noqa: BLE001
        logger.error(f"7501 核对：创建索引失败 {traceback.format_exc()}")
    _stop.clear()
    _thread = threading.Thread(target=_loop, name="sop7501-scheduler", daemon=True)
    _thread.start()
    logger.info(f"7501 核对：定时任务已启动，每 {INTERVAL_MINUTES} 分钟运行一次")


def stop_scheduler() -> None:
    """后端关闭时调用：停止定时线程；正在进行的运行标记为已中断并释放锁，重启后不用等锁过期。"""
    _stop.set()
    token, run_id = _current["token"], _current["run_id"]
    if not token:
        return
    try:
        if run_id:
            db[RUNS].update_one(
                {"_id": run_id, "status": "running"},
                {"$set": {"status": "interrupted", "error": INTERRUPTED_MSG, "finishedAt": _now()}},
            )
        _release_lock(token)
        logger.info("7501 核对：后端关闭，已中断正在进行的运行并释放运行锁")
    except Exception:  # noqa: BLE001
        logger.error(f"7501 核对：关闭时释放运行锁失败 {traceback.format_exc()}")


def next_run_at() -> Optional[str]:
    doc = db[STATE].find_one({"_id": "schedule"}) or {}
    return iso(doc.get("nextRunAt"))


if __name__ == "__main__":
    # 手动运行一次（在 qingguan_backend 目录下）：python -m app.sop7501.service
    ok = run_now("manual", "cli")
    print("完成" if ok else "已有运行在进行，稍后再试")
