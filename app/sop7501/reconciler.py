"""7501 税单与报关行账单的 SOP 核对：按 Entry 处理 7501 多版本、账单四向拆解、审计说明和问询话术。

由独立脚本 7501-sop-automation/sop_reconciler.py 移植，规则保持一致，另修改三处：
- 对应的 7501 只有草稿时，账单最多标「待核」（原来金额一致就标 ✓）；
- 一张账单含多个 Entry 时，金额全部识别在第一个 Entry 上，所有行统一标「待核」并提示人工拆分
  （原来第一个 Entry 拿整张账单的金额比对、其余 Entry 金额为 0，都会误报 ❌）；
- 超行费不再单独标「待核」：T-Link 按商业发票行数收（"additional invoice line above 5 @ USD 3.00/Invoice Line"），
  同一 HTS 的发票行在 7501 上会合并，7501 行数看不出发票行数。税费一致时标 ✓，差异说明里保留超行费提示。
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from app.sop7501.pdf_parser import Parsed7501, ParsedInvoice


@dataclass
class TaxRegisterRow:
    awb: str
    received_date: datetime
    transport_mode: str
    attachment_name: str
    entry_number: str
    port_code: str
    bl_or_awb: str
    ior: str
    import_date: Optional[datetime]
    declarant_date: Optional[datetime]
    total: float
    duty: float
    tax: float
    other: float
    record_date: datetime
    reference: str
    verification: str
    extra_lines_over_5: int
    has_version_conflict: bool = False
    line_count: int = 0
    source_path: str = ""
    is_draft: bool = False
    file_id: str = ""


@dataclass
class BillRegisterRow:
    check_result: str  # "✓" | "待核" | "❌"
    mawb: str
    entry_number: str
    invoice_no: str
    mpf: Optional[float]
    hmf: Optional[float]
    cotton_fee: Optional[float]
    duty: float
    tax: float
    customs_clearance: float
    customs_duty_and_fees: float
    total: float
    invoice_date_raw: str
    attachment_name: str
    lacey_act: Optional[float]
    tsca_fee: Optional[float]
    fda_fee: Optional[float]
    exam_handling: Optional[float]
    diff_note: Optional[str]
    inquiry_draft: Optional[str] = None
    extra_lines_billed: int = 0
    other_service_fees: float = 0.0
    source_path: str = ""
    file_id: str = ""


@dataclass
class AuditEvent:
    category: str
    target: str
    action: str
    detail: str


@dataclass
class ReconcileReport:
    tax_rows: List[TaxRegisterRow]
    bill_rows: List[BillRegisterRow]
    skipped_duplicate_7501: int = 0
    skipped_duplicate_invoices: int = 0
    conflict_entries: List[str] = field(default_factory=list)
    skipped_other_pdfs: List[str] = field(default_factory=list)
    audit_events: List[AuditEvent] = field(default_factory=list)


def _sort_key_7501(rec: Parsed7501) -> Tuple[bool, bool, datetime, datetime, bool, datetime]:
    """Prefer official (non-draft), complete continuation pages, newest declarant/creation, and clean filename."""
    d_decl = rec.declarant_date or datetime.min
    d_pdf = rec.pdf_created_at or datetime.min
    d_mtime = rec.file_mtime or datetime.min
    is_clean_name = ("__" not in rec.filename) and (" (" not in rec.filename)
    return (
        not rec.is_draft,
        not rec.missing_continuation,
        d_decl,
        d_pdf,
        is_clean_name,
        d_mtime,
    )


def _build_inquiry_draft(inv: ParsedInvoice, reason_summary: str) -> str:
    """Build a ready-to-send inquiry message for T-Link (chb.sea@ / ar@tlinklogistics.com)."""
    svc_total = round(inv.customs_clearance + inv.exam_handling + inv.other_service_fees, 2)
    return (
        f"【核对问询】Invoice {inv.invoice_no} / Entry {inv.entry_number or '待确认'} (MAWB: {inv.mawb})\n"
        f"核对情况：{reason_summary}\n"
        f"账单拆解：代垫政府税费 ${inv.customs_duty_and_fees:,.2f}；服务费(报关/查验/其他) ${svc_total:,.2f}。\n"
        "请协助提供以下4项核实材料后结案：\n"
        "1. ACE 系统当前正式接受的 7501 版本（请附完整续页）；\n"
        "2. 该 Entry 是否提交过 PSC (Post Summary Correction)；\n"
        "3. 该 Entry 目前在 CBP 的结算状态 (Liquidation / Statement Status)；\n"
        "4. 海关对该 Entry 的实际收款/退款/补缴凭证（若走 ACE 对账单付款请附 REV-104 账单号及实付凭证）"
        + ("；另请附查验费/超行费明细凭证。" if (inv.exam_handling > 0 or inv.extra_lines_billed > 0) else "。")
    )


def resolve_7501_versions(
    records: List[Parsed7501],
    run_date: datetime,
) -> Tuple[List[TaxRegisterRow], int, List[str], List[AuditEvent]]:
    """Apply SOP Step 2 rules grouped by Entry Number: merge identical 4-amounts, keep & cross-ref differing ones."""
    grouped: Dict[str, List[Parsed7501]] = defaultdict(list)
    for r in records:
        grouped[r.entry_number].append(r)

    tax_rows: List[TaxRegisterRow] = []
    merged_count = 0
    conflict_entries: List[str] = []
    audit_events: List[AuditEvent] = []

    for entry_no, items in sorted(grouped.items()):
        official = [x for x in items if not x.is_draft]
        drafts = [x for x in items if x.is_draft]
        if official and drafts:
            for d in drafts:
                audit_events.append(
                    AuditEvent("7501草稿过滤", d.filename, "已跳过草稿", f"同Entry {entry_no} 已有正式版，草稿不入表")
                )
        pool = official if official else items

        # Warn if same Entry Number appeared with differing AWB core values
        distinct_awbs = {x.awb_core for x in pool if x.awb_core}
        awb_mismatch_note = ""
        if len(distinct_awbs) > 1:
            awb_mismatch_note = f"[运单号冲突] 同Entry下文件运单号不一致({', '.join(sorted(distinct_awbs))})"
            audit_events.append(AuditEvent("7501运单冲突", entry_no, "需人工核实", awb_mismatch_note))

        # Bucket by exact 4-amount tuple (Duty, Tax, Other, Total)
        by_amounts: Dict[Tuple[float, float, float, float], List[Parsed7501]] = defaultdict(list)
        for item in pool:
            amt_key = (round(item.duty, 2), round(item.tax, 2), round(item.other, 2), round(item.total, 2))
            by_amounts[amt_key].append(item)

        distinct_versions: List[Tuple[Parsed7501, List[Parsed7501]]] = []
        for amt_key, same_amt_items in by_amounts.items():
            same_amt_items.sort(key=_sort_key_7501, reverse=True)
            chosen = same_amt_items[0]
            dropped_list = same_amt_items[1:]
            merged_count += len(dropped_list)
            for d_item in dropped_list:
                audit_events.append(
                    AuditEvent(
                        "7501同金额合并",
                        d_item.filename,
                        "已合并旧版",
                        f"与 {chosen.filename} (Entry {entry_no}) 四项税额一致(${chosen.total:,.2f})，保留较新件",
                    )
                )
            distinct_versions.append((chosen, dropped_list))

        has_conflict = len(distinct_versions) > 1
        if has_conflict:
            conflict_entries.append(entry_no)
            audit_events.append(
                AuditEvent(
                    "7501多版本分叉",
                    entry_no,
                    "保留全部版本并互标Ref",
                    f"共 {len(distinct_versions)} 个不同金额版本，严禁覆盖及重复汇总",
                )
            )

        version_summary = " / ".join(
            f"${v.total:,.2f}({v.filename})" for v, _ in sorted(distinct_versions, key=lambda pair: pair[0].total)
        )

        for rec, dropped_list in distinct_versions:
            notes: List[str] = []
            if dropped_list:
                notes.append(
                    f"[同金额版本已处理] 四项税额一致，合并 {len(dropped_list)} 份旧版本，保留较新合格件 {rec.filename}"
                )
            if has_conflict:
                notes.append(
                    f"[多版本金额差异待核] 同Entry存在{len(distinct_versions)}版不同金额({version_summary})，"
                    "互标Reference并均保留，不覆盖、汇总不重复加总，请向报关行核实ACE接受版本"
                )
            if rec.scac_prefix:
                notes.append(f"[前缀已核] 框12多{rec.scac_prefix}，保留完整B/L；去除{rec.scac_prefix}后运单一致")
            if not notes:
                pages_str = ",".join(str(p) for p in rec.pages_used)
                notes.append(f"[来源] {rec.filename} 第{pages_str}页 Entry Summary")
            if rec.port_of_unlading and rec.port_code and rec.port_of_unlading != rec.port_code:
                notes.append(f"[口岸已核] Box6申报口岸={rec.port_code}(Box20卸货口岸={rec.port_of_unlading})")
            if awb_mismatch_note:
                notes.append(awb_mismatch_note)
            if rec.warnings:
                notes.extend(f"[提示] {w}" for w in rec.warnings)

            if rec.is_draft:
                verif = "待核(草稿)"
            elif awb_mismatch_note:
                verif = "待核(运单冲突)"
            elif rec.awb_core and rec.bl_or_awb_raw:
                verif = "OK"
            else:
                verif = "待核"
                notes.append("[运单核对] A列或G列运单号缺失")

            clean_attach = (
                rec.filename
                if not rec.awb_core or rec.filename.startswith((f"{rec.awb_core}－", f"{rec.awb_core}-", f"{rec.awb_core}_"))
                else f"{rec.awb_core}－{rec.filename}"
            )

            tax_rows.append(
                TaxRegisterRow(
                    awb=rec.awb_core,
                    received_date=rec.received_date,
                    transport_mode=rec.transport_mode,
                    attachment_name=clean_attach,
                    entry_number=rec.entry_number,
                    port_code=rec.port_code,
                    bl_or_awb=rec.bl_or_awb_raw,
                    ior=rec.ior,
                    import_date=rec.import_date,
                    declarant_date=rec.declarant_date,
                    total=rec.total,
                    duty=rec.duty,
                    tax=rec.tax,
                    other=rec.other,
                    record_date=run_date,
                    reference="；".join(notes),
                    verification=verif,
                    extra_lines_over_5=rec.extra_lines_over_5,
                    has_version_conflict=has_conflict,
                    line_count=rec.line_count,
                    source_path=rec.source_path,
                    is_draft=rec.is_draft,
                    file_id=rec.sha256,
                )
            )

    return tax_rows, merged_count, conflict_entries, audit_events


def reconcile_all(
    parsed_7501s: List[Parsed7501],
    parsed_invoices: List[ParsedInvoice],
    skipped_other_pdfs: Optional[List[str]] = None,
    run_date: Optional[datetime] = None,
) -> ReconcileReport:
    """Run SOP Steps 2, 3, and 4 end-to-end."""
    now_date = (run_date or datetime.now()).replace(hour=0, minute=0, second=0, microsecond=0)
    tax_rows, merged_7501, conflict_entries, audit_events = resolve_7501_versions(parsed_7501s, now_date)

    tax_by_entry: Dict[str, List[TaxRegisterRow]] = defaultdict(list)
    for tr in tax_rows:
        tax_by_entry[tr.entry_number].append(tr)

    # Deduplicate invoices using 3-key rule: (Vendor, Invoice No., Entry, Line Details Hash)
    seen_inv_keys = set()
    unique_invoices: List[ParsedInvoice] = []
    skipped_dup_inv = 0
    for inv in parsed_invoices:
        dup_key = (inv.vendor, inv.invoice_no, inv.entry_number, inv.line_details_hash)
        if dup_key in seen_inv_keys:
            skipped_dup_inv += 1
            audit_events.append(
                AuditEvent(
                    "重复账单拦截",
                    inv.filename,
                    "已跳过重复账单",
                    f"供应商({inv.vendor}) + 发票号({inv.invoice_no}) + 明细完全一致",
                )
            )
            continue
        seen_inv_keys.add(dup_key)
        unique_invoices.append(inv)

    bill_rows: List[BillRegisterRow] = []
    for inv in unique_invoices:
        diff_parts: List[str] = []
        if inv.is_credit_or_debit:
            diff_parts.append(f"[贷项/补账] 关联原账单 {inv.original_invoice_ref or '待确认'}，仅单列差额，不重记原额")
        if inv.extra_service_details:
            extra_desc = "；".join(f"{name}=${amt:.2f}" for name, amt in inv.extra_service_details)
            diff_parts.append(f"[其他服务费明细] {extra_desc}")
        if inv.warnings:
            diff_parts.extend(f"[提示] {w}" for w in inv.warnings)

        matched_taxes = tax_by_entry.get(inv.entry_number, []) if inv.entry_number else []
        multi_entries = inv.entries_in_invoice if len(inv.entries_in_invoice) > 1 else []

        if multi_entries:
            check_result = "待核"
            registered = (
                "该Entry税单登记：" + " / ".join(f"${t.total:,.2f}" for t in matched_taxes)
                if matched_taxes else "该Entry税单登记表暂无对应7501"
            )
            reason = f"单张账单包含 {len(multi_entries)} 个 Entry（{', '.join(multi_entries)}），需人工拆分各 Entry 费用后再核对"
            diff_parts.append(
                f"[多Entry账单待拆分] {inv.invoice_no} 含 {len(multi_entries)} 个 Entry（{', '.join(multi_entries)}），"
                f"识别出的金额全部记在第一个 Entry 上，不能直接与单个 Entry 的 7501 比对；{registered}。"
            )
        elif not matched_taxes:
            check_result = "待核"
            reason = f"税单登记表暂未找到 {inv.entry_number or '该Entry'} 对应7501"
            diff_parts.append(
                f"[税单未登记] {inv.mawb}；{inv.entry_number or '无Entry'}；税单登记表无对应记录，请查来源并补充7501后再核对（不提前入账/不标已付款）。"
            )
        elif len(matched_taxes) > 1:
            check_result = "待核"
            sorted_vers = sorted(matched_taxes, key=lambda x: x.total)
            ver_desc = " / ".join(f"${v.total:,.2f}" for v in sorted_vers)
            high_v = sorted_vers[-1]
            gap_high = round(high_v.total - inv.customs_duty_and_fees, 2)
            svc_fees = round(inv.customs_clearance + inv.exam_handling + inv.other_service_fees, 2)
            reason = f"同Entry有{len(sorted_vers)}版7501({ver_desc})，账单政府税费 ${inv.customs_duty_and_fees:,.2f}，与高版差 ${abs(gap_high):,.2f}"
            diff_parts.append(
                f"[多版本7501冲突待核] 同Entry存在{len(sorted_vers)}版7501（{ver_desc}），"
                f"账单政府税费小计 ${inv.customs_duty_and_fees:,.2f}（与高版差 ${abs(gap_high):,.2f}）。"
                f"未查清前不按较高/较新版入账、不标已付款；服务费(${svc_fees:,.2f})不冲抵税差。"
                "请向报关行索要：1)ACE当前接受版本 2)是否有PSC 3)结算状态 4)实收/退/补凭证。"
            )
        else:
            tr = matched_taxes[0]
            duty_diff = round(inv.duty - tr.duty, 2)
            inv_other = round(inv.mpf + inv.hmf + inv.cotton_fee, 2)
            other_diff = round(inv_other - tr.other, 2)
            gov_diff = round(inv.customs_duty_and_fees - tr.total, 2)

            tax_mismatch = abs(gov_diff) >= 0.01 or abs(duty_diff) >= 0.01 or abs(other_diff) >= 0.01
            extra_mismatch = inv.extra_lines_billed > tr.extra_lines_over_5

            if tr.is_draft:
                check_result = "待核"
                reason = f"对应 7501 只有草稿（{tr.attachment_name}），收到正式版前不核销"
                diff_parts.append(
                    f"[7501仅草稿] {inv.mawb}；{inv.entry_number}；USD（账单/草稿7501/差额）："
                    f"税费总额 {inv.customs_duty_and_fees:.2f}/{tr.total:.2f}/{gov_diff:+.2f}；"
                    "草稿不能作为正式税单，请向报关行索要 ACE 正式版 7501 后再核对。"
                )
            elif tax_mismatch:
                check_result = "❌"
                reason = f"账单政府税费 ${inv.customs_duty_and_fees:,.2f} 与7501 ${tr.total:,.2f} 相差 {gov_diff:+.2f}"
                diff_parts.append(
                    f"[税费差异] {inv.mawb}；{inv.entry_number}；USD（账单/7501/差额）："
                    f"Duty {inv.duty:.2f}/{tr.duty:.2f}/{duty_diff:+.2f}；"
                    f"Other税费 {inv_other:.2f}/{tr.other:.2f}/{other_diff:+.2f}；"
                    f"税费总额 {inv.customs_duty_and_fees:.2f}/{tr.total:.2f}/{gov_diff:+.2f}；"
                    "原因/版本待核，不覆盖且不按高额入账，请向报关行索要ACE当前版本/PSC/结算状态/实付凭证。"
                )
            else:
                check_result = "✓"
                reason = ""

            if extra_mismatch:
                # 只作提示，不影响核对结果（T-Link 按商业发票行数收超行费，7501 会合并同 HTS 的行）
                extra_fee = inv.extra_lines_billed * 3
                diff_parts.append(
                    f"[超行费提示] 账单按商业发票 {5 + inv.extra_lines_billed} 行计费、加收 {inv.extra_lines_billed}×$3=${extra_fee}；"
                    f"7501 第31格 {tr.line_count} 行（同 HTS 的发票行会合并），属报关服务费，不影响税费核对。"
                )

        if inv.exam_handling > 0 and check_result != "✓":
            diff_parts.append(f"[服务费提示] 查验操作费 ${inv.exam_handling:.2f} 属服务费，不可冲抵税差，需另核查验凭证。")

        inquiry_draft = _build_inquiry_draft(inv, reason) if check_result != "✓" else None

        bill_rows.append(
            BillRegisterRow(
                check_result=check_result,
                mawb=inv.mawb,
                entry_number=inv.entry_number,
                invoice_no=inv.invoice_no,
                mpf=inv.mpf if inv.mpf else None,
                hmf=inv.hmf if inv.hmf else None,
                cotton_fee=inv.cotton_fee if inv.cotton_fee else None,
                duty=inv.duty,
                tax=inv.tax,
                customs_clearance=inv.customs_clearance,
                customs_duty_and_fees=inv.customs_duty_and_fees,
                total=inv.total,
                invoice_date_raw=inv.invoice_date_raw,
                attachment_name=inv.filename,
                lacey_act=inv.lacey_act if inv.lacey_act else None,
                tsca_fee=inv.tsca_fee if inv.tsca_fee else None,
                fda_fee=inv.fda_fee if inv.fda_fee else None,
                exam_handling=inv.exam_handling if inv.exam_handling else None,
                diff_note=" ".join(diff_parts) if diff_parts else None,
                inquiry_draft=inquiry_draft,
                extra_lines_billed=inv.extra_lines_billed,
                other_service_fees=inv.other_service_fees,
                source_path=inv.source_path,
                file_id=inv.sha256,
            )
        )

    for skipped in skipped_other_pdfs or []:
        audit_events.append(AuditEvent("跳过非目标PDF", skipped, "已跳过", "非7501税单且非T-Link请款账单"))

    return ReconcileReport(
        tax_rows=tax_rows,
        bill_rows=bill_rows,
        skipped_duplicate_7501=merged_7501,
        skipped_duplicate_invoices=skipped_dup_inv,
        conflict_entries=conflict_entries,
        skipped_other_pdfs=skipped_other_pdfs or [],
        audit_events=audit_events,
    )
