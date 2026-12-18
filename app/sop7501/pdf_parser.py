"""按页面坐标识别 CBP Form 7501（Entry Summary + 续页）和报关行（T-Link）账单 PDF。

由独立脚本 7501-sop-automation/pdf_parser.py 移植，识别逻辑保持一致；
增加的内容：
- ParsedInvoice.entries_in_invoice：一张账单里出现的全部 Entry，供核对时判断多 Entry 账单；
- 账单单号保留后缀（BA00068612/B），按标题区分账单 / 贷项（CREDIT NOTE）/ 借项（DEBIT NOTE），
  供核对时把同一申报号的补账、贷项关联到原账单（SOP 第 3 步）；
- 只有服务费（如查验费）的 T-Link 账单也识别，不再当成非目标 PDF 跳过（SOP：逐项拆出查验操作费和其他服务费）；
- 贷项单的政府税费明细（Duty、MPF 等）按负数记，与括号里的 Customs Duty and Fees 一致；
- 预览 PDF 时可以用 mark_pdf() 在识别时实际读取的位置画红框（只在调用 mark_pdf 时记录，平时识别不受影响）；
- 贷项单上印的是 "DATE 10-Dec-26"（不是 INVOICE DATE），读不到 INVOICE DATE 时读单独一行的 DATE。
"""

from __future__ import annotations

import hashlib
import os
import re
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

try:
    import pymupdf as fitz
except ImportError:  # 旧版 PyMuPDF 只有 fitz 这个模块名（与 app/tools_auto 中的用法一致）
    import fitz

# Known 4-letter ocean carrier SCAC prefixes that appear in Box 12 (G column)
SCAC_PREFIX_RE = re.compile(r"^(EGLV|COSU|OOLU|HDUJ|HDMU|YMJA|ZIMU|MAEU|MSCU|CMDU|ONEY|WHLC|SMLM|MATS)")
DATE_RE = re.compile(r"\b(\d{2}/\d{2}/\d{2,4}|\d{4}-\d{2}-\d{2})\b")
MONEY_TOKEN_RE = re.compile(r"^\(?[-+]?\$?\d[\d,]*\.\d{2}\)?-?$")
MONEY_SEARCH_RE = re.compile(r"\(?[-+]?\$?\d[\d,]*\.\d{2}\)?-?")
ENTRY_NO_RE = re.compile(r"\b\d[A-Z0-9]{2}-\d{7}-\d\b")
# 账单标题：INVOICE / CREDIT NOTE / DEBIT NOTE + 申报号 + 可选后缀（/A、/B…表示同一申报号之后的补账、贷项、重开）
BILL_TITLE_RE = re.compile(
    r"^\s*(INVOICE|CREDIT\s+(?:NOTE|MEMO)|DEBIT\s+(?:NOTE|MEMO))\s+([A-Z]{2}\d{6,})(?:/([A-Z]{1,2}))?\b", re.MULTILINE
)
ADJUST_TITLE_RE = re.compile(r"\b(?:CREDIT|DEBIT)\s+(?:NOTE|MEMO)\b", re.IGNORECASE)


def parse_date_str(val: Optional[str]) -> Optional[datetime]:
    """Parse common US/ISO date strings (MM/DD/YYYY, MM/DD/YY, YYYY-MM-DD, DD-Mon-YY)."""
    if not val:
        return None
    s = val.strip()
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d", "%d-%b-%y", "%d-%b-%Y"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def parse_pdf_creation_date(doc: fitz.Document) -> Optional[datetime]:
    """Extract PDF metadata creationDate (e.g. 'D:20261102190535-06\\'00\\'') if present."""
    raw = (doc.metadata or {}).get("creationDate") or ""
    m = re.match(r"D:(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})", raw)
    if not m:
        return None
    try:
        return datetime(
            int(m.group(1)), int(m.group(2)), int(m.group(3)),
            int(m.group(4)), int(m.group(5)), int(m.group(6)),
        )
    except ValueError:
        return None


def parse_money(val: Optional[str]) -> float:
    """Convert '$1,239.73', '1205.15', '(200.00)', or '200.00-' into signed rounded float."""
    if not val:
        return 0.0
    m = MONEY_SEARCH_RE.search(val.replace(" ", ""))
    if not m:
        return 0.0
    token = m.group(0)
    is_neg = (token.startswith("(") and token.endswith(")")) or token.endswith("-") or token.startswith("-")
    cleaned = token.strip("()+-").replace("$", "").replace(",", "")
    num = round(float(cleaned), 2)
    return -num if is_neg and num > 0 else num


def extract_mbl_from_filename(filename: str) -> str:
    """SOP rule: extract complete waybill before first '_' (or '-Entry'), preserving letters & leading zeros."""
    stem = os.path.splitext(os.path.basename(filename))[0]
    if "_" in stem:
        candidate = stem.split("_", 1)[0].strip()
    elif "-Entry" in stem:
        candidate = stem.split("-Entry", 1)[0].strip()
    elif "－" in stem:
        candidate = stem.split("－", 1)[0].strip()
    else:
        candidate = stem.strip()
    return candidate


def strip_scac_prefix(waybill: str) -> Tuple[str, Optional[str]]:
    """Return (core_waybill, detected_prefix) while preserving leading zeros."""
    wb = (waybill or "").strip()
    m = SCAC_PREFIX_RE.match(wb)
    if m:
        prefix = m.group(1)
        return wb[len(prefix):], prefix
    return wb, None


def compute_sha256(file_path: str) -> str:
    h = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


@dataclass
class Parsed7501:
    source_path: str
    filename: str
    sha256: str
    file_mtime: datetime
    pdf_created_at: Optional[datetime]
    received_date: datetime
    entry_number: str
    port_code: str
    port_of_unlading: str
    transport_mode: str
    bl_or_awb_raw: str
    awb_core: str
    scac_prefix: Optional[str]
    ior: str
    import_date: Optional[datetime]
    declarant_date: Optional[datetime]
    summary_date: Optional[datetime]
    entry_date: Optional[datetime]
    duty: float
    tax: float
    other: float
    total: float
    line_count: int
    extra_lines_over_5: int
    pages_used: List[int]
    expected_pages: Optional[int]
    missing_continuation: bool
    is_draft: bool
    broker_file_no: str
    warnings: List[str] = field(default_factory=list)


@dataclass
class ParsedInvoice:
    source_path: str
    filename: str
    sha256: str
    vendor: str
    invoice_no: str
    invoice_date_raw: str
    invoice_date: Optional[datetime]
    mawb: str
    entry_number: str
    mpf: float
    hmf: float
    cotton_fee: float
    duty: float
    tax: float
    customs_clearance: float
    clearance_base: float
    extra_lines_billed: int
    customs_duty_and_fees: float
    total: float
    lacey_act: float
    tsca_fee: float
    fda_fee: float
    exam_handling: float
    other_service_fees: float
    extra_service_details: List[Tuple[str, float]] = field(default_factory=list)
    is_credit_or_debit: bool = False
    original_invoice_ref: str = ""
    line_details_hash: str = ""
    warnings: List[str] = field(default_factory=list)
    entries_in_invoice: List[str] = field(default_factory=list)
    doc_no: str = ""  # 单号，含后缀，如 BA00068612/B（与 invoice_no 相同）
    base_no: str = ""  # 申报号（不含后缀），同一申报号的补账、贷项、重开据此关联
    suffix: str = ""  # 后缀字母，原账单为空
    doc_type: str = "invoice"  # invoice 账单 / credit 贷项 / debit 借项
    has_gov_block: bool = False  # 是否有 Customs Duty and Fees（政府税费）这一项
    current_amounts: bool = False  # 明细是 "Current Amounts"（调整后的累计金额），不是本单收取的金额


# ---------------------------------------------------------------- 识别位置标注（预览时画红框）
# mark_pdf() 识别期间这里是一个列表，记录每个识别值所在的页码和坐标；平时为 None，下面的 _mark* 直接返回
_MARKS: ContextVar[Optional[List[Dict[str, Any]]]] = ContextVar("sop7501_marks", default=None)


def _marking() -> bool:
    return _MARKS.get() is not None


def _mark(page: fitz.Page, rect, label: str, value: Any = None) -> None:
    marks = _MARKS.get()
    if marks is None or not rect:
        return
    marks.append({"page": page.number, "rect": tuple(float(v) for v in tuple(rect)[:4]), "label": label, "value": value})


def _mark_words(page: fitz.Page, words, label: str, value: Any = None) -> None:
    """把识别时取到的几个词合起来画一个框。"""
    if words and _marking():
        _mark(page, (min(w[0] for w in words), min(w[1] for w in words), max(w[2] for w in words), max(w[3] for w in words)),
              label, value)


def _mark_token(page: fitz.Page, area: Tuple[float, float, float, float], token: str, label: str, value: Any = None) -> None:
    """在识别时取值的区域里，标出包含 token 的第一个词（就是被取到的那个值）。"""
    if not token or not _marking():
        return
    hit = next((w for w in _words_in_rect(page, *area) if token in w[4]), None)
    if hit:
        _mark(page, hit[:4], label, value)


def _mark_near_label(page: fitz.Page, label_text: str, token: str, label: str, value: Any = None, below: float = 30) -> None:
    """按正文正则取到的值：在页面标签（如 INVOICE DATE、MAWB）右边或下方找这个值并标出。"""
    if not token or not _marking():
        return
    for r in page.search_for(label_text):
        hit = next((w for w in _words_in_rect(page, r.x0 - 2, r.y0 - 3, 600, r.y1 + below) if w[4] == token), None)
        if hit:
            _mark(page, hit[:4], label, value)
            return


def _first_word(page: fitz.Page, token: str) -> Optional[Tuple[float, float, float, float]]:
    """页面上最靠上的、与 token 完全相同的词。"""
    hits = [w for w in page.get_text("words") if w[4] == token]
    return min(hits, key=lambda w: (w[1], w[0]))[:4] if hits else None


def _words_in_rect(page: fitz.Page, x0: float, y0: float, x1: float, y1: float) -> List[Tuple[float, float, float, float, str]]:
    """Return sorted words intersecting the rectangle."""
    words = []
    for w in page.get_text("words"):
        wx0, wy0, wx1, wy1, text, *_ = w
        cx = (wx0 + wx1) / 2.0
        cy = (wy0 + wy1) / 2.0
        if x0 <= cx <= x1 and y0 <= cy <= y1:
            words.append((wx0, wy0, wx1, wy1, text))
    words.sort(key=lambda item: (round(item[1], 1), item[0]))
    return words


def _text_in_rect(page: fitz.Page, x0: float, y0: float, x1: float, y1: float) -> str:
    return " ".join(w[4] for w in _words_in_rect(page, x0, y0, x1, y1)).strip()


def _find_label_y(page: fitz.Page, anchor: str) -> Optional[Tuple[float, float, float, float]]:
    hits = page.search_for(anchor)
    if not hits:
        return None
    r = hits[0]
    return (r.x0, r.y0, r.x1, r.y1)


def _count_commodity_lines(page: fitz.Page, min_y: float, max_y: float = 765.0) -> List[str]:
    """Count 3-digit Line No. markers (001, 002...) strictly in Box 31 left column."""
    found = []
    for wx0, wy0, wx1, wy1, text in _words_in_rect(page, 15, min_y, 44, max_y):
        if re.fullmatch(r"\d{3}", text):
            _mark(page, (wx0, wy0, wx1, wy1), "" if found else "Line No.", text)
            found.append(text)
    return found


def _parse_7501_page_group(
    doc: fitz.Document,
    main_idx: int,
    cont_indices: List[int],
    file_path: str,
    sha256: str,
    mtime: datetime,
    pdf_created_at: Optional[datetime],
    override_received_date: Optional[datetime] = None,
    override_mbl: Optional[str] = None,
) -> Optional[Parsed7501]:
    page = doc[main_idx]
    full_text = page.get_text()
    warnings: List[str] = []

    is_draft = bool(re.search(r"\bDRAFT\b", full_text, re.IGNORECASE))
    if is_draft:
        warnings.append("检测到 DRAFT 草稿字样，按 SOP 仅作参考，严禁直接当作正式税单")
        if _marking():
            for r in page.search_for("DRAFT")[:1]:
                _mark(page, r, "DRAFT", "草稿（不作为正式税单）")

    r_box1 = _find_label_y(page, "1. Filer")
    if not r_box1:
        return None
    top_y = r_box1[1]

    entry_matches = ENTRY_NO_RE.findall(_text_in_rect(page, 20, top_y + 10, 145, top_y + 26))
    entry_no = entry_matches[0] if entry_matches else ""
    if entry_no:
        _mark_token(page, (20, top_y + 10, 145, top_y + 26), entry_no, "Entry Number", entry_no)
    else:
        all_entry = ENTRY_NO_RE.findall(full_text)
        entry_no = all_entry[0] if all_entry else ""
        if entry_no and _marking():
            _mark(page, _first_word(page, entry_no), "Entry Number", entry_no)
    if not entry_no:
        return None

    r_box3 = _find_label_y(page, "3. Summary Date")
    r_box6 = _find_label_y(page, "6. Port Code")
    r_box7 = _find_label_y(page, "7. Entry Date")

    summary_date = None
    if r_box3:
        s_txt = _text_in_rect(page, r_box3[0] - 4, r_box3[3], r_box3[2] + 15, r_box3[3] + 16)
        m_d = DATE_RE.search(s_txt)
        summary_date = parse_date_str(m_d.group(1)) if m_d else None

    port_code = ""
    if r_box6:
        p_area = (r_box6[0] - 4, r_box6[3], (r_box7[0] - 2) if r_box7 else r_box6[2] + 15, r_box6[3] + 16)
        p_txt = _text_in_rect(page, *p_area)
        m_p = re.search(r"\b\d{4}\b", p_txt)
        port_code = m_p.group(0) if m_p else ""
        _mark_token(page, p_area, port_code, "Port Code", port_code)

    entry_date = None
    if r_box7:
        e_txt = _text_in_rect(page, r_box7[0] - 4, r_box7[3], 560, r_box7[3] + 16)
        m_d = DATE_RE.search(e_txt)
        entry_date = parse_date_str(m_d.group(1)) if m_d else None

    r_box9 = _find_label_y(page, "9. Mode")
    r_box11 = _find_label_y(page, "11. Import Date")
    mode_code = ""
    if r_box9:
        m_area = (r_box9[0] - 4, r_box9[3], r_box9[2] + 35, r_box9[3] + 16)
        m_txt = _text_in_rect(page, *m_area)
        m_m = re.search(r"\b\d{2}\b", m_txt)
        mode_code = m_m.group(0) if m_m else ""
        _mark_token(page, m_area, mode_code, "Mode", f"{mode_code}（40 空运 / 10、11 海运）")
    if mode_code == "40":
        transport_mode = "空运"
    elif mode_code in ("10", "11"):
        transport_mode = "海运"
    else:
        transport_mode = mode_code or "空运"

    import_date = None
    if r_box11:
        i_area = (r_box11[0] - 4, r_box11[3], 560, r_box11[3] + 16)
        i_txt = _text_in_rect(page, *i_area)
        m_d = DATE_RE.search(i_txt)
        import_date = parse_date_str(m_d.group(1)) if m_d else None
        if m_d:
            _mark_token(page, i_area, m_d.group(1), "Import Date", m_d.group(1))

    r_box12 = _find_label_y(page, "12. B/L")
    r_box13 = _find_label_y(page, "13. Manufacturer")
    bl_raw = ""
    if r_box12:
        bl_x1 = (r_box13[0] - 2) if r_box13 else 170
        tokens = _words_in_rect(page, 20, r_box12[3], bl_x1, r_box12[3] + 16)
        if tokens:
            bl_raw = tokens[0][4].strip()
            _mark(page, tokens[0][:4], "B/L or AWB", bl_raw)
    if not bl_raw:
        # Fallback: Box 32 MASTER BILL/AWB line
        r_mb = _find_label_y(page, "MASTER BILL/AWB")
        if r_mb:
            mb_words = _words_in_rect(page, r_mb[0] - 4, r_mb[3], r_mb[2] + 10, r_mb[3] + 16)
            if mb_words:
                bl_raw = mb_words[0][4].strip()
                _mark(page, mb_words[0][:4], "B/L or AWB", bl_raw)

    r_box20 = _find_label_y(page, "20. U.S. Port")
    port_unlading = ""
    if r_box20:
        u_txt = _text_in_rect(page, r_box20[0] - 4, r_box20[3], 560, r_box20[3] + 16)
        m_u = re.search(r"\b\d{4}\b", u_txt)
        port_unlading = m_u.group(0) if m_u else ""

    r_box30 = _find_label_y(page, "30. Importer")
    ior = ""
    if r_box30:
        ior_lines_words = _words_in_rect(page, r_box30[0] - 4, r_box30[3], 555, r_box30[3] + 15)
        ior = " ".join(w[4] for w in ior_lines_words).strip()
        _mark_words(page, ior_lines_words, "IOR", ior)

    def extract_box_amount(anchor: str, label: str) -> float:
        r = _find_label_y(page, anchor)
        if not r:
            return 0.0
        area = (r[0] - 4, r[3] - 2, 565, r[3] + 18)
        txt = _text_in_rect(page, *area)
        amount = parse_money(txt)
        if _marking():
            hit = next((w for w in _words_in_rect(page, *area) if MONEY_SEARCH_RE.search(w[4])), None)
            if hit:
                _mark(page, hit[:4], label, f"{amount:,.2f}")
        return amount

    duty = extract_box_amount("41. Duty", "Duty")
    tax = extract_box_amount("42. Tax", "Tax")
    other = extract_box_amount("43. Other", "Other")
    total = extract_box_amount("44. Total", "Total")

    # Self-check 7501 vertical arithmetic: Duty + Tax + Other == Total
    calc_total = round(duty + tax + other, 2)
    if total > 0 and abs(calc_total - total) >= 0.02:
        warnings.append(f"7501自检预警：Duty+Tax+Other={calc_total:.2f} 与 Box44 Total={total:.2f} 不一致")

    r_box45 = _find_label_y(page, "45. DECLARANT")
    declarant_date = None
    if r_box45:
        d_area = (380, r_box45[3] - 2, 565, r_box45[3] + 18)
        d_txt = _text_in_rect(page, *d_area)
        m_d = DATE_RE.search(d_txt)
        declarant_date = parse_date_str(m_d.group(1)) if m_d else None
        if m_d:
            _mark_token(page, d_area, m_d.group(1), "Declarant Date", m_d.group(1))

    r_box47 = _find_label_y(page, "47. Broker")
    broker_file_no = ""
    if r_box47:
        broker_file_no = _text_in_rect(page, r_box47[0] - 4, r_box47[3], 565, r_box47[3] + 24)

    r_other_summary = _find_label_y(page, "Other Fee Summary")
    main_max_y = (r_other_summary[1] - 4) if r_other_summary else 515.0
    line_nos = _count_commodity_lines(page, 365, main_max_y)
    for c_idx in cont_indices:
        line_nos.extend(_count_commodity_lines(doc[c_idx], 150, 760))

    seen_lines = []
    for ln in line_nos:
        if ln not in seen_lines:
            seen_lines.append(ln)
    line_count = len(seen_lines)
    if seen_lines and seen_lines[-1].isdigit():
        max_num = max(int(x) for x in seen_lines)
        if max_num > line_count:
            warnings.append(f"商品行号跳号（最大 {max_num}，实数 {line_count} 行），请核对是否漏页")
            line_count = max_num

    m_pg = re.search(r"Page\s+1\s+of\s+(\d+)", full_text, re.IGNORECASE)
    expected_pages = int(m_pg.group(1)) if m_pg else None
    actual_7501_pages = 1 + len(cont_indices)
    missing_cont = bool(expected_pages and actual_7501_pages < expected_pages)
    if missing_cont:
        warnings.append(f"7501 标注共 {expected_pages} 页，当前仅提取到 {actual_7501_pages} 页（疑漏续页）")

    fname_mbl = override_mbl or extract_mbl_from_filename(file_path)
    core_from_bl, scac_prefix = strip_scac_prefix(bl_raw)
    if bl_raw:
        awb_core = core_from_bl
        bl_or_awb_raw = bl_raw
    else:
        awb_core, scac_prefix = strip_scac_prefix(fname_mbl)
        bl_or_awb_raw = fname_mbl

    if not bl_raw and fname_mbl:
        warnings.append("Box 12 为空，运单号回退取自邮件/文件名")

    # Prefer explicit email Received Date, then PDF creation date, then file mtime
    rec_dt = (override_received_date or pdf_created_at or mtime).replace(hour=0, minute=0, second=0, microsecond=0)

    return Parsed7501(
        source_path=file_path,
        filename=os.path.basename(file_path),
        sha256=sha256,
        file_mtime=mtime,
        pdf_created_at=pdf_created_at,
        received_date=rec_dt,
        entry_number=entry_no,
        port_code=port_code,
        port_of_unlading=port_unlading,
        transport_mode=transport_mode,
        bl_or_awb_raw=bl_or_awb_raw,
        awb_core=awb_core,
        scac_prefix=scac_prefix,
        ior=ior,
        import_date=import_date,
        declarant_date=declarant_date,
        summary_date=summary_date,
        entry_date=entry_date,
        duty=duty,
        tax=tax,
        other=other,
        total=total,
        line_count=line_count,
        extra_lines_over_5=max(0, line_count - 5),
        pages_used=[main_idx + 1] + [c + 1 for c in cont_indices],
        expected_pages=expected_pages,
        missing_continuation=missing_cont,
        is_draft=is_draft,
        broker_file_no=broker_file_no,
        warnings=warnings,
    )


def _group_words_by_row(words: List[Tuple[float, float, float, float, str]], y_tol: float = 3.5) -> List[List[Tuple[float, float, float, float, str]]]:
    """Group PyMuPDF word tuples into horizontal visual lines."""
    if not words:
        return []
    sorted_w = sorted(words, key=lambda w: (w[1], w[0]))
    rows: List[List[Tuple[float, float, float, float, str]]] = [[sorted_w[0]]]
    for w in sorted_w[1:]:
        if abs(w[1] - rows[-1][0][1]) <= y_tol:
            rows[-1].append(w)
        else:
            rows[-1].sort(key=lambda item: item[0])
            rows.append([w])
    rows[-1].sort(key=lambda item: item[0])
    return rows


def parse_invoice_pdf(doc: fitz.Document, file_path: str, sha256: str) -> List[ParsedInvoice]:
    """Coordinate-aware parser for T-Link Broker Invoices (handles any QTY, Credit/Debit, unseen fees)."""
    full_text = "\n".join(page.get_text() for page in doc)
    upper_text = full_text.upper()
    is_titled_adjust = bool(ADJUST_TITLE_RE.search(full_text))
    if ("INVOICE" not in upper_text and not is_titled_adjust) or (
        "CUSTOMS DUTY AND FEES" not in upper_text
        and "CUSTOMS CLEARANCE" not in upper_text
        and "CREDIT" not in upper_text
        and "DEBIT" not in upper_text
        # 只有服务费的 T-Link 账单（如查验费）也有 CHARGES IN USD 费用表
        and "CHARGES IN USD" not in upper_text
    ):
        return []

    warnings: List[str] = []
    m_title = BILL_TITLE_RE.search(full_text)
    if m_title:
        title_kind, base_no, suffix = m_title.group(1).upper(), m_title.group(2), m_title.group(3) or ""
    else:
        m_inv = re.search(r"(?:INVOICE|DECLARATION|CREDIT\s+(?:NOTE|MEMO)|DEBIT\s+(?:NOTE|MEMO))\s+([A-Z]{2}\d{6,})", full_text)
        if not m_inv:
            m_inv = re.search(r"\b([A-Z]{2}\d{6,})\b", full_text)
        base_no = m_inv.group(1) if m_inv else os.path.splitext(os.path.basename(file_path))[0]
        m_suffix = re.search(rf"\b{re.escape(base_no)}/([A-Z]{{1,2}})\b", full_text)
        suffix = m_suffix.group(1) if m_suffix else ""
        m_adj = ADJUST_TITLE_RE.search(full_text)
        title_kind = m_adj.group(0).upper() if m_adj else "INVOICE"
    doc_type = "credit" if title_kind.startswith("CREDIT") else "debit" if title_kind.startswith("DEBIT") else "invoice"
    invoice_no = f"{base_no}/{suffix}" if suffix else base_no
    if _marking() and len(doc) > 0:
        _mark(doc[0], _first_word(doc[0], invoice_no) or _first_word(doc[0], base_no), "Invoice No.",
              f"{invoice_no}（{'贷项' if doc_type == 'credit' else '借项' if doc_type == 'debit' else '账单'}）")

    m_idate = re.search(r"INVOICE\s+DATE\s+([^\n]+)", full_text)
    date_label = "INVOICE DATE"
    if not m_idate:
        # 贷项单（CREDIT NOTE）的日期栏只写 DATE
        m_idate = re.search(r"^\s*DATE\s+(\d{1,2}-[A-Za-z]{3}-\d{2,4})\s*$", full_text, re.MULTILINE)
        date_label = "DATE"
    invoice_date_raw = m_idate.group(1).strip() if m_idate else ""
    invoice_date = parse_date_str(invoice_date_raw)
    if invoice_date_raw and len(doc) > 0:
        _mark_near_label(doc[0], date_label, invoice_date_raw.split()[0], "Invoice Date", invoice_date_raw, below=4)

    vendor = "T-LINK LOGISTICS INC." if "T-LINK LOGISTICS" in upper_text else "UNKNOWN BROKER"

    mawb = ""
    m_mawb = re.search(r"MAWB\s+HAWB\s*\n[^\n]*?\n\s*([A-Z0-9]+)", full_text)
    if m_mawb:
        mawb = m_mawb.group(1).strip()
        if len(doc) > 0:
            _mark_near_label(doc[0], "MAWB", mawb, "MAWB", mawb, below=24)
    else:
        # Sea invoices use 'OCEAN BILL OF LADING' column in header
        r_obl = _find_label_y(doc[0], "OCEAN BILL OF LADING") if len(doc) > 0 else None
        if r_obl:
            obl_words = _words_in_rect(doc[0], r_obl[0] - 4, r_obl[3], r_obl[2] + 30, r_obl[3] + 18)
            if obl_words:
                mawb = obl_words[0][4].strip()
                _mark(doc[0], obl_words[0][:4], "B/L", mawb)
        if not mawb:
            m_mbl = re.search(r"Master[:\s]*([A-Z0-9]+)", full_text, re.IGNORECASE)
            if m_mbl:
                mawb = m_mbl.group(1).strip()
                if len(doc) > 0:
                    _mark_near_label(doc[0], "Master", mawb, "MAWB", mawb, below=4)

    entries = list(dict.fromkeys(ENTRY_NO_RE.findall(full_text)))
    if _marking():
        for e in entries:
            hit = next(((pg, r) for pg in doc for r in [_first_word(pg, e)] if r), None)
            if hit:
                _mark(hit[0], hit[1], "Entry Number", e)
    if not entries:
        warnings.append("账单内未识别到完整 Entry Number，仅可按运单线索排查")
        entries = [""]

    is_credit = doc_type == "credit"
    is_debit = doc_type == "debit"
    # 补账、贷项、重开都挂在同一申报号（原账单号）下
    orig_ref = base_no if (suffix or doc_type != "invoice") else ""
    current_amounts = bool(re.search(r"Current\s+Amounts", full_text, re.IGNORECASE))
    # 单据上只要出现 Customs Duty and Fees 就算有政府税费（即使没识别出金额），避免识别失误被当成「仅服务费」
    has_gov_block = "CUSTOMS DUTY AND FEES" in upper_text

    # Coordinate-based table parsing across pages
    mpf = hmf = cotton_fee = duty = tax = 0.0
    customs_clearance = 0.0
    clearance_base = 65.0
    extra_lines_billed = 0
    customs_duty_and_fees = 0.0
    lacey_act = tsca_fee = fda_fee = exam_handling = 0.0
    other_service_fees = 0.0
    extra_service_details: List[Tuple[str, float]] = []
    charges_lines_for_hash: List[str] = []

    for page in doc:
        r_hdr = _find_label_y(page, "CHARGES IN USD")
        if not r_hdr:
            continue
        amt_col_x = r_hdr[0] - 25.0  # right-most CHARGES IN USD column start (~465)
        r_qty = _find_label_y(page, "QTY")
        qty_col_x = (r_qty[0] - 25.0) if r_qty else 380.0

        r_end = _find_label_y(page, "TOTAL CHARGES") or _find_label_y(page, "SUBTOTAL")
        end_y = (r_end[1] - 4) if r_end else 760.0

        words = _words_in_rect(page, 20, r_hdr[3] + 2, 580, end_y)
        rows = _group_words_by_row(words)

        pending_desc: List[str] = []
        in_gov_block = False

        for row_words in rows:
            desc_words = [w[4] for w in row_words if w[0] < qty_col_x]
            right_hits = [w for w in row_words if w[0] >= amt_col_x and MONEY_TOKEN_RE.match(w[4])]
            right_words = [w[4] for w in right_hits]
            row_text = " ".join(w[4] for w in row_words)
            charges_lines_for_hash.append(row_text)

            if right_words:
                amt = parse_money(right_words[-1])
                desc_str = " ".join(pending_desc + desc_words).strip()
                pending_desc.clear()
                in_gov_block = False
                d_low = desc_str.lower()

                if "customs clearance" in d_low:
                    customs_clearance = round(customs_clearance + amt, 2)
                    fee_label = "Customs Clearance"
                    m_add = re.search(r"Base\s+Rate\s+USD\s+(\d+(?:\.\d{2})?)\s*\+\s*(\d+)\s+additional", desc_str, re.IGNORECASE)
                    if m_add:
                        clearance_base = float(m_add.group(1))
                        extra_lines_billed += int(m_add.group(2))
                        _mark_words(page, [w for w in row_words if w[0] < qty_col_x], "Extra Lines",
                                    f"加收 {m_add.group(2)} 行")
                elif "customs duty and fees" in d_low:
                    customs_duty_and_fees = round(customs_duty_and_fees + amt, 2)
                    in_gov_block = True
                    has_gov_block = True
                    fee_label = "Customs Duty and Fees"
                elif "exam handling" in d_low:
                    exam_handling = round(exam_handling + amt, 2)
                    fee_label = "Exam Handling"
                elif "lacey act" in d_low:
                    lacey_act = round(lacey_act + amt, 2)
                    fee_label = "Lacey Act"
                elif "tsca" in d_low:
                    tsca_fee = round(tsca_fee + amt, 2)
                    fee_label = "TSCA Fee"
                elif "fda" in d_low:
                    fda_fee = round(fda_fee + amt, 2)
                    fee_label = "FDA Fee"
                else:
                    other_service_fees = round(other_service_fees + amt, 2)
                    extra_service_details.append((desc_str or "未命名服务费", amt))
                    fee_label = "Other Service Fee"
                _mark(page, right_hits[-1][:4], fee_label, f"{amt:,.2f}")
            else:
                # Sub-line under Customs Duty and Fees OR continuation of multi-line description
                sub_money = None
                sub_hit = None
                for w in reversed(row_words):
                    if w[0] < amt_col_x and MONEY_TOKEN_RE.match(w[4]):
                        sub_money = parse_money(w[4])
                        sub_hit = w
                        break

                if in_gov_block and sub_money is not None:
                    sub_desc = " ".join(w[4] for w in row_words if not MONEY_TOKEN_RE.match(w[4])).lower()
                    sub_label = ""
                    if "merchandise processing" in sub_desc or "mpf" in sub_desc:
                        mpf = round(mpf + sub_money, 2)
                        sub_label = "MPF"
                    elif "harbor maintenance" in sub_desc or "hmf" in sub_desc:
                        hmf = round(hmf + sub_money, 2)
                        sub_label = "HMF"
                    elif "cotton" in sub_desc:
                        cotton_fee = round(cotton_fee + sub_money, 2)
                        sub_label = "Cotton Fee"
                    elif "tax" in sub_desc:
                        tax = round(tax + sub_money, 2)
                        sub_label = "Tax"
                    elif "duty" in sub_desc:
                        duty = round(duty + sub_money, 2)
                        sub_label = "Duty"
                    if sub_label:
                        note = "（贷项单按负数计）" if is_credit else "（Current Amounts：调整后的累计金额）" if current_amounts else ""
                        _mark(page, sub_hit[:4], sub_label, f"{sub_money:,.2f}{note}")
                elif desc_words:
                    line_txt = " ".join(desc_words)
                    # Check if additional invoice line note spilled onto the next line right after Customs Clearance
                    m_add = re.search(r"Base\s+Rate\s+USD\s+(\d+(?:\.\d{2})?)\s*\+\s*(\d+)\s+additional", line_txt, re.IGNORECASE)
                    if m_add and customs_clearance > 0 and extra_lines_billed == 0:
                        clearance_base = float(m_add.group(1))
                        extra_lines_billed += int(m_add.group(2))
                        _mark_words(page, [w for w in row_words if w[0] < qty_col_x], "Extra Lines", f"加收 {m_add.group(2)} 行")
                    else:
                        pending_desc.append(line_txt)

    if extra_lines_billed == 0 and customs_clearance > clearance_base and round(customs_clearance - clearance_base, 2) % 3 == 0:
        extra_lines_billed = int(round((customs_clearance - clearance_base) / 3.0))

    if customs_duty_and_fees == 0.0 and any((duty, tax, mpf, hmf, cotton_fee)):
        customs_duty_and_fees = round(duty + tax + mpf + hmf + cotton_fee, 2)
        has_gov_block = True

    # 贷项单里 Customs Duty and Fees 带括号（负数），下面的 Duty、MPF 等明细不带括号，按负数记
    if is_credit and customs_duty_and_fees < 0:
        duty, tax, mpf, hmf, cotton_fee = (-abs(v) if v else 0.0 for v in (duty, tax, mpf, hmf, cotton_fee))

    m_tot = re.search(r"TOTAL\s+USD\s+(\(?[-+]?\$?\d[\d,]*\.\d{2}\)?-?)", full_text, re.IGNORECASE)
    if not m_tot:
        m_tot = re.search(r"SUBTOTAL\s+(\(?[-+]?\$?\d[\d,]*\.\d{2}\)?-?)", full_text, re.IGNORECASE)
    total = parse_money(m_tot.group(1)) if m_tot else round(
        customs_duty_and_fees + customs_clearance + exam_handling + lacey_act + tsca_fee + fda_fee + other_service_fees, 2
    )
    if m_tot and _marking():
        anchor = "TOTAL USD" if re.match(r"TOTAL", m_tot.group(0), re.IGNORECASE) else "SUBTOTAL"
        for pg in doc:
            before = len(_MARKS.get())
            _mark_near_label(pg, anchor, m_tot.group(1), "Total", f"{total:,.2f}", below=6)
            if len(_MARKS.get()) > before:
                break

    if is_credit and total > 0:
        # Preserve negative sign for Credit Notes if PDF showed unsigned positive under Credit Memo
        warnings.append("检测到贷项单(Credit)，请复核正负号方向")

    # Arithmetic self-check across all split categories
    split_total = round(
        customs_duty_and_fees + customs_clearance + exam_handling + lacey_act + tsca_fee + fda_fee + other_service_fees,
        2,
    )
    if abs(split_total - total) >= 0.02:
        warnings.append(f"账单自检预警：拆分费用合计=${split_total:.2f} 与账单Total=${total:.2f} 不一致")

    sub_gov_sum = round(duty + tax + mpf + hmf + cotton_fee, 2)
    # "Current Amounts" 是调整后的累计金额，本来就不等于本单收取的 Customs Duty and Fees
    if (not current_amounts and customs_duty_and_fees != 0.0 and sub_gov_sum != 0.0
            and abs(sub_gov_sum - customs_duty_and_fees) >= 0.02):
        warnings.append(f"政府税费明细之和(${sub_gov_sum:.2f})与Customs Duty and Fees(${customs_duty_and_fees:.2f})不相等")

    details_raw = " | ".join(charges_lines_for_hash) if charges_lines_for_hash else full_text
    line_details_hash = hashlib.sha256(re.sub(r"\s+", " ", details_raw).encode("utf-8")).hexdigest()[:16]

    if len(entries) > 1:
        warnings.append(f"单张账单包含 {len(entries)} 个 Entry ({', '.join(entries)})，需人工拆分各Entry对应费用")

    results: List[ParsedInvoice] = []
    for idx, entry_no in enumerate(entries):
        results.append(
            ParsedInvoice(
                source_path=file_path,
                filename=os.path.basename(file_path),
                sha256=sha256,
                vendor=vendor,
                invoice_no=invoice_no,
                invoice_date_raw=invoice_date_raw,
                invoice_date=invoice_date,
                mawb=mawb,
                entry_number=entry_no,
                mpf=mpf if idx == 0 else 0.0,
                hmf=hmf if idx == 0 else 0.0,
                cotton_fee=cotton_fee if idx == 0 else 0.0,
                duty=duty if idx == 0 else 0.0,
                tax=tax if idx == 0 else 0.0,
                customs_clearance=customs_clearance if idx == 0 else 0.0,
                clearance_base=clearance_base,
                extra_lines_billed=extra_lines_billed if idx == 0 else 0,
                customs_duty_and_fees=customs_duty_and_fees if idx == 0 else 0.0,
                total=total if idx == 0 else 0.0,
                lacey_act=lacey_act if idx == 0 else 0.0,
                tsca_fee=tsca_fee if idx == 0 else 0.0,
                fda_fee=fda_fee if idx == 0 else 0.0,
                exam_handling=exam_handling if idx == 0 else 0.0,
                other_service_fees=other_service_fees if idx == 0 else 0.0,
                extra_service_details=list(extra_service_details) if idx == 0 else [],
                is_credit_or_debit=(is_credit or is_debit),
                original_invoice_ref=orig_ref,
                line_details_hash=line_details_hash,
                warnings=list(warnings),
                entries_in_invoice=[e for e in entries if e],
                doc_no=invoice_no,
                base_no=base_no,
                suffix=suffix,
                doc_type=doc_type,
                has_gov_block=has_gov_block,
                current_amounts=current_amounts,
            )
        )
    return results


def parse_pdf_file(
    file_path: str,
    override_received_date: Optional[datetime] = None,
    override_mbl: Optional[str] = None,
) -> Tuple[List[Parsed7501], List[ParsedInvoice], str]:
    """Auto-detect and parse any PDF file as 7501 Entry Summary(s) and/or Broker Invoice(s)."""
    sha256 = compute_sha256(file_path)
    mtime = datetime.fromtimestamp(os.path.getmtime(file_path))
    doc = fitz.open(file_path)
    try:
        pdf_created_at = parse_pdf_creation_date(doc)
        first_txt = doc[0].get_text() if len(doc) > 0 else ""
        if ("INVOICE" in first_txt.upper() or ADJUST_TITLE_RE.search(first_txt)) and (
            "CUSTOMS DUTY AND FEES" in first_txt.upper()
            or "CUSTOMS CLEARANCE" in first_txt.upper()
            or "CHARGES IN USD" in first_txt.upper()
        ):
            invs = parse_invoice_pdf(doc, file_path, sha256)
            return ([], invs, "invoice" if invs else "unknown")

        entries_found: List[Parsed7501] = []
        i = 0
        while i < len(doc):
            txt = doc[i].get_text()
            is_7501_main = (
                "ENTRY SUMMARY" in txt.upper()
                and "CONTINUATION SHEET" not in txt.upper()
                and "IMMEDIATE DELIVERY" not in txt.upper()
                and "1. Filer" in txt
            )
            if is_7501_main:
                cont_pages: List[int] = []
                j = i + 1
                while j < len(doc):
                    ctxt = doc[j].get_text()
                    if "ENTRY SUMMARY CONTINUATION SHEET" in ctxt.upper():
                        cont_pages.append(j)
                        j += 1
                    else:
                        break
                marked = len(_MARKS.get() or [])
                parsed = _parse_7501_page_group(
                    doc, i, cont_pages, file_path, sha256, mtime, pdf_created_at,
                    override_received_date=override_received_date,
                    override_mbl=override_mbl,
                )
                if parsed:
                    entries_found.append(parsed)
                elif _marking():
                    del _MARKS.get()[marked:]  # 这组页面最终没识别成 7501，去掉途中记下的位置
                i = j
            else:
                i += 1

        if entries_found:
            return (entries_found, [], "7501")

        invs = parse_invoice_pdf(doc, file_path, sha256)
        if invs:
            return ([], invs, "invoice")
        return ([], [], "unknown")
    finally:
        doc.close()


# ---------------------------------------------------------------- 预览：在识别位置画红框
MARK_COLOR = (0.86, 0.1, 0.1)
MARK_FONT_SIZE = 6.0
# 第一个红框所在页的命名位置：预览时用 viewer.html#nameddest=sop7501mark 直接打开到这一页
# （7501 常在整包文件的第 4、5 页；pdf.js 默认不按 PDF 的 OpenAction 跳页，命名位置可以）
MARK_DEST = "sop7501mark"


def _add_named_dest(doc: fitz.Document, name: str, page_index: int) -> None:
    dest = f"[{doc[page_index].xref} 0 R /XYZ null null null]"
    cat = doc.pdf_catalog()
    kind, value = doc.xref_get_key(cat, "Dests")
    if kind == "null":
        doc.xref_set_key(cat, "Dests", f"<</{name} {dest}>>")
    elif kind == "xref":
        doc.xref_set_key(int(value.split()[0]), name, dest)
    elif kind == "dict":
        doc.xref_set_key(cat, f"Dests/{name}", dest)


def _place_label(page: fitz.Page, rect: fitz.Rect, text: str, taken: List[fitz.Rect]) -> None:
    """红框旁边写上字段名：依次试框的右边、左边、上方、下方，放在不压住原文字和其他标注的位置；
    都放不下就不写（悬停红框仍可看识别结果）。"""
    width = fitz.get_text_length(text, fontname="helv", fontsize=MARK_FONT_SIZE)
    h = MARK_FONT_SIZE
    for x, y in (
        (rect.x1 + 1.5, rect.y1 - 1.5),
        (rect.x0 - 1.5 - width, rect.y1 - 1.5),
        (rect.x1 - width, rect.y0 - 1),
        (rect.x1 - width, rect.y1 + h),
        (rect.x0, rect.y0 - 1),
        (rect.x0, rect.y1 + h),
    ):
        box = fitz.Rect(x - 0.5, y - h * 0.8, x + width + 0.5, y + 1)
        if not page.rect.contains(box) or any(box.intersects(t) for t in taken):
            continue
        page.insert_text((x, y), text, fontname="helv", fontsize=MARK_FONT_SIZE, color=MARK_COLOR)
        taken.append(box)
        return


def mark_pdf(file_path: str) -> Tuple[bytes, Optional[int], int]:
    """按识别逻辑把 PDF 再识别一遍，在每个识别值实际读取的位置画红框、旁边写字段名；
    鼠标悬停红框可看识别结果（PDF 批注）。返回 (标注后的 PDF, 第一个红框所在页（从 1 开始）, 红框数)。
    标注只在内存里生成，不改原文件。"""
    token = _MARKS.set([])
    try:
        parse_pdf_file(file_path)
        marks = list(_MARKS.get() or [])
    finally:
        _MARKS.reset(token)
    doc = fitz.open(file_path)
    try:
        seen = set()
        count = 0
        # 识别用的文字坐标是页面未旋转时的方向：有旋转的页先转正再画，画完转回去（红框随页面一起旋转）
        rotations = {i: doc[i].rotation for i in {m["page"] for m in marks} if doc[i].rotation}
        for i in rotations:
            doc[i].set_rotation(0)
        # 每页已经占用的位置：原文字 + 红框 + 已写的字段名（字段名不能压住它们）
        taken: Dict[int, List[fitz.Rect]] = {}
        for m in marks:
            if m["page"] not in taken:
                taken[m["page"]] = [fitz.Rect(w[:4]) + (0.5, 0.8, -0.5, -0.8) for w in doc[m["page"]].get_text("words")]
            taken[m["page"]].append(fitz.Rect(m["rect"]) + (-2, -1.5, 2, 1.5))
        for m in marks:
            key = (m["page"], tuple(round(v) for v in m["rect"]), m["label"])
            if key in seen:
                continue
            seen.add(key)
            page = doc[m["page"]]
            rect = fitz.Rect(m["rect"]) + (-1.5, -1, 1.5, 1)
            annot = page.add_rect_annot(rect)
            annot.set_colors(stroke=MARK_COLOR)
            annot.set_border(width=1)
            annot.set_info(title="系统识别", content=f"{m['label'] or '识别'}：{m['value']}")
            annot.update()
            if m["label"]:
                _place_label(page, rect, m["label"], taken[m["page"]])
            count += 1
        for i, rot in rotations.items():
            doc[i].set_rotation(rot)
        first = min((m["page"] for m in marks), default=None)
        if first is not None:
            _add_named_dest(doc, MARK_DEST, first)
        return doc.tobytes(deflate=True), (first + 1 if first is not None else None), count
    finally:
        doc.close()
