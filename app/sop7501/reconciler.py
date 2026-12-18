"""7501 税单与报关行账单的 SOP 核对：按 Entry 处理 7501 多版本、账单四向拆解、审计说明和问询话术。

由独立脚本 7501-sop-automation/sop_reconciler.py 移植，规则保持一致，另修正：
- 对应的 7501 只有草稿时，账单最多标「待核」（原来金额一致就标 ✓）；
- 一张账单含多个 Entry 时，金额全部识别在第一个 Entry 上，所有行统一标「待核」并提示人工拆分
  （原来第一个 Entry 拿整张账单的金额比对、其余 Entry 金额为 0，都会误报 ❌）；
- SOP 第 3 步「补账和贷项关联原账单，单列差额，不把原金额再记一遍」：同一申报号（BA00068612、
  BA00068612/A 贷项、BA00068612/B 重开……）+ 同一 Entry 的单据作为一组，每张单据单列一行（贷项为负数），
  政府税费按组求净额后只与 7501 比一次，组内各行显示同一核对结果；
  组里没有原账单（早于抓取范围）时标「待核」；最后一张是贷项、还没重开时标「待核」；
  整组都没有政府税费（只有查验费等服务费）时不涉及税单核对，标 ✓（2026-12-16 与使用方确认）；
- 重复账单排查（SOP 第 3 步）：同一单号收到多份明细不同的单据时不相加，以开票日期较新的一份计算并标「待核」；
  同一 Entry 有多组不同申报号的账单都收了政府税费时，可能重复收费，原为 ✓ 的标「待核」。
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field, replace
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
    version_status: str = ""  # "" / accepted（已确认的 ACE 接受版本）/ superseded（非接受版本）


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
    base_no: str = ""  # 申报号（同组单据相同）
    doc_type: str = "invoice"  # invoice / credit / debit
    doc_role: str = "原账单"  # 原账单 / 贷项 / 借项 / 补开 / 同号旧份（同一单号明细不同的较早一份，不计入净额）
    chain_seq: int = 0  # 在组内的顺序（原账单、/A、/B…）
    chain_size: int = 1  # 组内单据数
    chain_net_gov: float = 0.0  # 组内政府税费净额（与 7501 比对的金额）
    chain_net_service: float = 0.0  # 组内服务费净额
    # 与 7501 比对用的净额明细（单张账单就是它自己的金额）：Duty、Tax、Other（MPF + HMF + 棉花费，对 7501 Box 43）
    chain_net_duty: float = 0.0
    chain_net_tax: float = 0.0
    chain_net_other: float = 0.0
    compared_with_7501: bool = False  # 本组是否按金额与 7501 比对过（页面对照表据此决定是否标出差额）
    chain_note: Optional[str] = None  # 整组的核对说明（diff_note 里属于整组的部分）
    doc_note: Optional[str] = None  # 这张单据自己的说明（其他服务费明细、识别提示）
    chain_net: Dict[str, float] = field(default_factory=dict)  # 整组净额（各金额列，账单表一组一行时显示）
    is_chain_head: bool = True  # 组内最后一张（问询话术只放在这一行）


# 账单表一组一行时显示的净额列（与 ParsedInvoice 字段同名）
CHAIN_NET_FIELDS = (
    "mpf", "hmf", "cotton_fee", "duty", "tax", "customs_clearance", "customs_duty_and_fees", "total",
    "lacey_act", "tsca_fee", "fda_fee", "exam_handling", "other_service_fees",
)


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
    confirmed_versions: Optional[Dict[str, Dict]] = None,
) -> Tuple[List[TaxRegisterRow], int, List[str], List[AuditEvent]]:
    """Apply SOP Step 2 rules grouped by Entry Number: merge identical 4-amounts, keep & cross-ref differing ones.

    confirmed_versions：{Entry: {"fileId", "by", "at", "note"}}，报关行确认 ACE 接受版本后由使用方在页面上选定。
    选定的版本为准（参与汇总和账单核对），其余版本保留在登记表中、标为非接受版本（SOP：等报关行确认）。"""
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
        # 使用方已确认 ACE 接受版本：选中的文件可能是被合并的同金额旧件，按其金额找到对应版本
        accepted: Optional[Parsed7501] = None
        conf = (confirmed_versions or {}).get(entry_no)
        if conf and has_conflict:
            accepted = next(
                (v for v, dropped in distinct_versions if conf.get("fileId") in {v.sha256, *(d.sha256 for d in dropped)}),
                None,
            )
            if accepted is None:
                audit_events.append(AuditEvent(
                    "ACE版本确认失效", entry_no, "需重新确认",
                    f"之前确认的版本文件已不在（可能已作废），请重新确认 ACE 接受版本（原确认：{conf.get('by')}）",
                ))
        elif conf:
            audit_events.append(AuditEvent(
                "ACE版本确认失效", entry_no, "无需确认", "该 Entry 已没有多版本冲突，之前的版本确认不再使用",
            ))
        if has_conflict and accepted is None:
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
            version_status = ""
            if accepted is not None:
                when = conf.get("at").strftime("%Y-%m-%d %H:%M") if isinstance(conf.get("at"), datetime) else ""
                if rec is accepted:
                    version_status = "accepted"
                    notes.append(
                        f"[已确认 ACE 版本] {conf.get('by')} {when} 确认以本版（${rec.total:,.2f}）为准：{conf.get('note') or ''}"
                    )
                else:
                    version_status = "superseded"
                    notes.append(
                        f"[非 ACE 接受版本] 已确认以 {accepted.filename}（${accepted.total:,.2f}）为准，"
                        "本版保留登记，不计入汇总、不参与账单核对"
                    )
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
                    has_version_conflict=has_conflict and accepted is None,
                    version_status=version_status,
                    line_count=rec.line_count,
                    source_path=rec.source_path,
                    is_draft=rec.is_draft,
                    file_id=rec.sha256,
                )
            )

    return tax_rows, merged_count, conflict_entries, audit_events


def _suffix_rank(suffix: str) -> int:
    """原账单 0，/A 1，/B 2 … /Z 26，/AA 27 …"""
    n = 0
    for ch in suffix or "":
        n = n * 26 + (ord(ch) - ord("A") + 1)
    return n


def _doc_role(inv: ParsedInvoice) -> str:
    if inv.doc_type == "credit":
        return "贷项"
    if inv.doc_type == "debit":
        return "借项"
    return "补开" if inv.suffix else "原账单"


def _net_invoice(docs: List[ParsedInvoice], base_no: str) -> ParsedInvoice:
    """同一申报号的一组单据合成一张「净额账单」：金额按正负相加（贷项为负），用于与 7501 比对。"""
    bills = [d for d in docs if d.doc_type != "credit"]
    anchor = bills[-1] if bills else docs[-1]

    def total_of(attr: str) -> float:
        return round(sum(getattr(d, attr) for d in docs), 2)

    # Duty / MPF 等明细：最后一张有政府税费的账单带 "Current Amounts" 时，它就是调整后的累计金额，直接用；否则按正负相加
    gov_bills = [d for d in bills if d.has_gov_block]
    breakdown_src = gov_bills[-1] if gov_bills and gov_bills[-1].current_amounts else None
    breakdown = {
        k: (getattr(breakdown_src, k) if breakdown_src else total_of(k))
        for k in ("duty", "tax", "mpf", "hmf", "cotton_fee")
    }
    clearance_bills = [d for d in bills if d.customs_clearance > 0]
    multi = max((d.entries_in_invoice for d in docs), key=len)
    return replace(
        anchor,
        invoice_no=f"{base_no}（{'、'.join(d.invoice_no for d in docs)}）",
        mawb=next((d.mawb for d in docs if d.mawb), anchor.mawb),
        customs_duty_and_fees=total_of("customs_duty_and_fees"),
        customs_clearance=total_of("customs_clearance"),
        exam_handling=total_of("exam_handling"),
        lacey_act=total_of("lacey_act"),
        tsca_fee=total_of("tsca_fee"),
        fda_fee=total_of("fda_fee"),
        other_service_fees=total_of("other_service_fees"),
        total=total_of("total"),
        extra_lines_billed=clearance_bills[-1].extra_lines_billed if clearance_bills else 0,
        extra_service_details=[],
        warnings=[],
        entries_in_invoice=list(multi),
        is_credit_or_debit=False,
        **breakdown,
    )


def _chain_summary(docs: List[ParsedInvoice], base_no: str, net: ParsedInvoice) -> str:
    svc = round(
        net.customs_clearance + net.exam_handling + net.lacey_act + net.tsca_fee + net.fda_fee + net.other_service_fees, 2
    )
    if not any(d.has_gov_block for d in docs):
        steps = "、".join(f"{d.invoice_no} {_doc_role(d)} {d.total:+,.2f}" for d in docs)
        return f"[补账/贷项关联] 申报号 {base_no} 共 {len(docs)} 张单据，服务费：{steps} → 净额 ${svc:,.2f}，不重复计入原金额。"
    steps = "、".join(f"{d.invoice_no} {_doc_role(d)} {d.customs_duty_and_fees:+,.2f}" for d in docs)
    return (
        f"[补账/贷项关联] 申报号 {base_no} 共 {len(docs)} 张单据，政府税费：{steps} "
        f"→ 净额 ${net.customs_duty_and_fees:,.2f}（服务费净额 ${svc:,.2f}）；按净额与 7501 核对，不重复计入原金额。"
    )


def _compare_with_7501(inv: ParsedInvoice, matched_taxes: List[TaxRegisterRow]) -> Tuple[str, str, List[str]]:
    """账单（或同一申报号的净额）与对应 Entry 的 7501 比对，返回 (核对结果, 问询摘要, 差异说明)。规则与原脚本相同。"""
    diff_parts: List[str] = []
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
        elif extra_mismatch:
            check_result = "待核"
            reason = f"税额一致(${inv.customs_duty_and_fees:,.2f})，但超行费加收{inv.extra_lines_billed}行，7501仅见{tr.line_count}行"
        else:
            check_result = "✓"
            reason = ""

        if extra_mismatch:
            extra_fee = inv.extra_lines_billed * 3
            diff_parts.append(
                f"[超行费待核] 账单计费{5 + inv.extra_lines_billed}行、加收{inv.extra_lines_billed}×$3=${extra_fee}；"
                f"当前7501第31格共{tr.line_count}行（超5行数={tr.extra_lines_over_5}），待核实续页与行数口径。"
            )

    if inv.exam_handling > 0 and check_result != "✓":
        diff_parts.append(f"[服务费提示] 查验操作费 ${inv.exam_handling:.2f} 属服务费，不可冲抵税差，需另核查验凭证。")


    return check_result, reason, diff_parts


def reconcile_all(
    parsed_7501s: List[Parsed7501],
    parsed_invoices: List[ParsedInvoice],
    skipped_other_pdfs: Optional[List[str]] = None,
    run_date: Optional[datetime] = None,
    confirmed_versions: Optional[Dict[str, Dict]] = None,
) -> ReconcileReport:
    """Run SOP Steps 2, 3, and 4 end-to-end."""
    now_date = (run_date or datetime.now()).replace(hour=0, minute=0, second=0, microsecond=0)
    tax_rows, merged_7501, conflict_entries, audit_events = resolve_7501_versions(
        parsed_7501s, now_date, confirmed_versions
    )

    # 非 ACE 接受版本不参与账单核对
    tax_by_entry: Dict[str, List[TaxRegisterRow]] = defaultdict(list)
    for tr in tax_rows:
        if tr.version_status != "superseded":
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
    # SOP 第 3 步：同一申报号 + 同一 Entry 的原账单、贷项、补开作为一组，按组求净额后与 7501 比一次
    # 不按供应商分组：T-Link 的贷项单上没有公司名（识别为 UNKNOWN BROKER），但写明 "CANCELS … INVOICE 申报号"
    chains: Dict[Tuple[str, str], List[ParsedInvoice]] = defaultdict(list)
    for inv in unique_invoices:
        chains[(inv.base_no or inv.invoice_no, inv.entry_number)].append(inv)

    results: List[Dict] = []
    for (base_no, entry_no), docs in chains.items():
        docs.sort(key=lambda d: (_suffix_rank(d.suffix), d.invoice_date or datetime.min, d.doc_type != "credit"))
        # 同一单号（含后缀）收到多份明细不同的单据（查重时明细不同就不算重复）：不相加，以排在最后
        # （开票日期较新）的一份计算，其余单列并标注，整组待核
        latest: Dict[Tuple[str, str], ParsedInvoice] = {}
        for d in docs:
            latest[(d.invoice_no, d.doc_type)] = d
        effective = [d for d in docs if latest[(d.invoice_no, d.doc_type)] is d]
        superseded = [d for d in docs if latest[(d.invoice_no, d.doc_type)] is not d]
        single = len(effective) == 1 and not effective[0].suffix and effective[0].doc_type == "invoice"
        net = effective[0] if single else _net_invoice(effective, base_no)
        matched_taxes = tax_by_entry.get(net.entry_number, []) if net.entry_number else []
        has_gov = any(d.has_gov_block for d in effective)
        has_original = any(not d.suffix and d.doc_type == "invoice" for d in effective)
        chain_parts: List[str] = []
        if not single:
            chain_parts.append(_chain_summary(effective, base_no, net))

        compared = False  # 是否按金额与 7501 比对过（仅服务费、原账单未抓到、冲销待重开、多 Entry 账单都没有比）
        if not has_gov:
            check_result, reason = "✓", ""
            chain_parts.append(
                f"[仅服务费] 申报号 {base_no} 的单据只有服务费（报关/查验/其他），没有代垫政府税费，不涉及税单核对；金额计入服务费合计。"
            )
            if not has_original:
                chain_parts.append(f"[原账单未抓到] 未收到申报号 {base_no} 的原账单（可能早于抓取范围），本组只登记已收到的单据。")
        elif not single and not has_original:
            check_result = "待核"
            reason = f"申报号 {base_no} 的原账单未抓到，无法计算净政府税费"
            chain_parts.append(
                f"[原账单未抓到] 只收到 {'、'.join(d.invoice_no for d in effective)}，未收到原账单 {base_no}（可能早于抓取范围），"
                "无法计算本申报号的净政府税费；上传原账单 PDF 后会自动重新核对（不提前入账/不标已付款）。"
            )
        elif effective[-1].doc_type == "credit":
            check_result = "待核"
            reason = f"申报号 {base_no} 已被 {effective[-1].invoice_no} 冲销，尚未收到重开账单"
            chain_parts.append(
                f"[冲销待重开] 最后一张是贷项单 {effective[-1].invoice_no}，冲销后净政府税费 ${net.customs_duty_and_fees:,.2f}，"
                "等收到重开账单后再与 7501 核对（不提前入账/不标已付款）。"
            )
        else:
            check_result, reason, cmp_parts = _compare_with_7501(net, matched_taxes)
            chain_parts.extend(cmp_parts)
            compared = bool(matched_taxes) and len(net.entries_in_invoice) <= 1

        if superseded:
            for no in dict.fromkeys(d.invoice_no for d in superseded):
                copies = [d for d in docs if d.invoice_no == no]
                amounts = " / ".join(f"${d.customs_duty_and_fees:,.2f}" for d in copies)
                chain_parts.append(
                    f"[同号单据明细不同] {no} 收到 {len(copies)} 份明细不同的单据（政府税费 {amounts}），不重复相加，"
                    "暂以开票日期较新的一份计算；请向报关行确认以哪份为准（不重复付款）。"
                )
            if check_result == "✓":
                check_result, reason = "待核", "同一单号收到多份明细不同的单据"
        results.append({
            "base_no": base_no, "entry": entry_no, "docs": docs, "superseded": superseded, "net": net,
            "has_gov": has_gov, "result": check_result, "reason": reason, "parts": chain_parts, "compared": compared,
        })

    # SOP 第 3 步「重复账单排查」：同一 Entry 有多组（不同申报号）账单都收了政府税费，可能重复收费；
    # 原来 ✓ 的改为待核（❌ 保持），注明另一组的申报号和金额
    by_entry: Dict[str, List[Dict]] = defaultdict(list)
    for r in results:
        if r["entry"] and r["has_gov"] and abs(r["net"].customs_duty_and_fees) >= 0.01:
            by_entry[r["entry"]].append(r)
    for entry_no, group in by_entry.items():
        if len(group) < 2:
            continue
        desc = " / ".join(f"{r['base_no']} ${r['net'].customs_duty_and_fees:,.2f}" for r in group)
        for r in group:
            r["parts"].append(
                f"[同Entry多张账单] {entry_no} 有 {len(group)} 组不同申报号的账单都收了政府税费（{desc}），"
                "可能重复收费；核实前不重复付款，请向报关行确认。"
            )
            if r["result"] == "✓":
                r["result"], r["reason"] = "待核", f"{entry_no} 有 {len(group)} 组账单都收了政府税费（{desc}）"

    for r in results:
        base_no, docs, net, check_result, reason, chain_parts = (
            r["base_no"], r["docs"], r["net"], r["result"], r["reason"], r["parts"]
        )
        net_service = round(
            net.customs_clearance + net.exam_handling + net.lacey_act + net.tsca_fee + net.fda_fee + net.other_service_fees, 2
        )
        inquiry_draft = _build_inquiry_draft(net, reason) if check_result != "✓" else None
        for seq, inv in enumerate(docs):
            row_parts: List[str] = []
            if inv.extra_service_details:
                extra_desc = "；".join(f"{name}=${amt:.2f}" for name, amt in inv.extra_service_details)
                row_parts.append(f"[其他服务费明细] {extra_desc}")
            if inv.warnings:
                row_parts.extend(f"[提示] {w}" for w in inv.warnings)
            diff_parts = chain_parts + row_parts
            is_head = seq == len(docs) - 1
            chain_net = {k: round(getattr(net, k), 2) for k in CHAIN_NET_FIELDS}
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
                    inquiry_draft=inquiry_draft if is_head else None,
                    extra_lines_billed=inv.extra_lines_billed,
                    other_service_fees=inv.other_service_fees,
                    source_path=inv.source_path,
                    file_id=inv.sha256,
                    base_no=base_no,
                    doc_type=inv.doc_type,
                    doc_role="同号旧份" if any(inv is d for d in r["superseded"]) else _doc_role(inv),
                    chain_seq=seq,
                    chain_size=len(docs),
                    chain_net_gov=net.customs_duty_and_fees,
                    chain_net_service=net_service,
                    chain_net_duty=net.duty,
                    chain_net_tax=net.tax,
                    chain_net_other=round(net.mpf + net.hmf + net.cotton_fee, 2),
                    compared_with_7501=r["compared"],
                    chain_note=" ".join(chain_parts) if chain_parts else None,
                    doc_note=" ".join(row_parts) if row_parts else None,
                    chain_net=chain_net,
                    is_chain_head=is_head,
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
