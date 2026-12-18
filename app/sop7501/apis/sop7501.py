"""7501 税单与报关行账单核对的接口（页面 /business/sop7501）。

数据由后台定时任务（app/sop7501/service.py）每 30 分钟从 customs@hubs-scs.com 抓取 T-Link 邮件后生成，
也可以在页面上「立即执行」或手动上传 PDF。接口权限由 Casbin 控制，角色见 app/sop7501/setup_roles.py：
  sop7501_viewer   查看两张登记表、统计、运行记录、PDF
  sop7501_operator 另外可以立即执行、上传 PDF、人工处理（账单结案、确认 ACE 版本、作废误传的 PDF）
"""
import re
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, File, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse, Response
from loguru import logger
from pydantic import BaseModel

from app.db_mongo import db
from app.sop7501 import mailbox, pdf_parser, service
from app.sop7501.service import BILL_ROWS, FILES, RUNS, STATE, TAX_ROWS

sop7501_router = APIRouter(prefix="/sop7501", tags=["7501税单核对"])

MAX_UPLOAD_FILES = 30
MAX_UPLOAD_SIZE = 20 * 1024 * 1024
FILE_ID_RE = re.compile(r"^[0-9a-f]{64}$")
ENTRY_RE = re.compile(r"^[0-9A-Z]{3}-\d{7}-\d$")
REVIEW_ACTIONS = {
    "resolve_bill": "chainKey", "unresolve_bill": "chainKey",
    "confirm_version": "entryNumber", "unconfirm_version": "entryNumber",
    "exclude_file": "fileId", "restore_file": "fileId",
}
DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# 账单行上附带的 7501 字段（与税单登记表的列对应）
TAX_MATCH_FIELDS = {
    k: 1 for k in (
        "entryNumber", "fileId", "attachmentName", "receivedDate", "awb", "blOrAwb", "importDate", "declarantDate",
        "total", "duty", "tax", "other", "verification", "versionStatus", "hasVersionConflict", "isDraft",
        "lineCount", "extraLinesOver5", "reference",
    )
}
BILL_RESULTS = ("✓", "待核", "❌")
ROW_HIDDEN = {"gen": 0}


def _user(request: Request) -> str:
    username = (getattr(request.state, "user", None) or {}).get("sub")
    if not username:
        raise HTTPException(status_code=401, detail="请先登录")
    return username


def _contains(q: str, keys: List[str]) -> Dict[str, Any]:
    pattern = {"$regex": re.escape(q.strip()), "$options": "i"}
    return {"$or": [{k: pattern} for k in keys]}


def _day_range(field: str, date_from: Optional[str], date_to: Optional[str]) -> Dict[str, Any]:
    cond: Dict[str, str] = {}
    for op, v in (("$gte", date_from), ("$lte", date_to)):
        if v:
            if not DAY_RE.match(v):
                raise HTTPException(status_code=400, detail="日期格式应为 YYYY-MM-DD")
            cond[op] = v
    return {field: cond} if cond else {}


def _page(collection: str, query: Dict[str, Any], sort: List, page: int, page_size: int) -> Dict[str, Any]:
    total = db[collection].count_documents(query)
    cursor = db[collection].find(query, ROW_HIDDEN).sort(sort).skip((page - 1) * page_size).limit(page_size)
    items = []
    for d in cursor:
        d["id"] = d.pop("_id")
        items.append(d)
    return {"items": items, "total": total, "page": page, "pageSize": page_size}


def _run_public(run: Dict[str, Any]) -> Dict[str, Any]:
    out = {k: v for k, v in run.items() if k not in ("_id", "startedAt", "finishedAt")}
    out.update(id=run["_id"], startedAt=service.iso(run.get("startedAt")), finishedAt=service.iso(run.get("finishedAt")))
    return out


@sop7501_router.get("/overview", summary="7501核对：运行状态与统计看板")
def overview(request: Request):
    _user(request)
    cfg = mailbox.config_from_env()
    state = db[STATE].find_one({"_id": "state"}) or {}
    last = db[RUNS].find_one({}, sort=[("startedAt", -1)])
    return {
        "mailConfigured": cfg is not None,
        "mailbox": cfg.user if cfg else None,
        "schedulerEnabled": service.scheduler_enabled(),
        "intervalMinutes": service.INTERVAL_MINUTES,
        "nextRunAt": service.next_run_at() if service.scheduler_enabled() else None,
        **service.lock_status(),
        "lastRun": _run_public(last) if last else None,
        "mailOkAt": service.iso(state.get("mailOkAt")),
        # 邮箱连续抓取失败的开始时间和最近错误（已发报警邮件）
        "mailFailingSince": service.iso(state.get("mailFailingSince")),
        "mailLastError": state.get("mailLastError"),
        "rebuiltAt": service.iso(state.get("rebuiltAt")),
        "conflictEntries": state.get("conflictEntries") or [],
        "kpis": state.get("kpis"),
    }


@sop7501_router.get("/tax-rows", summary="7501核对：税单登记")
def tax_rows(
    request: Request,
    q: str = "",
    verification: str = Query("", description="OK / pending"),
    conflict: bool = False,
    date_from: Optional[str] = Query(None, alias="dateFrom"),
    date_to: Optional[str] = Query(None, alias="dateTo"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500, alias="pageSize"),
):
    _user(request)
    conds: List[Dict[str, Any]] = []
    if q.strip():
        conds.append(_contains(q, ["awb", "entryNumber", "blOrAwb", "ior", "attachmentName"]))
    if verification == "OK":
        conds.append({"verification": "OK"})
    elif verification == "pending":
        conds.append({"verification": {"$ne": "OK"}})
    if conflict:
        conds.append({"hasVersionConflict": True})
    rng = _day_range("receivedDate", date_from, date_to)
    if rng:
        conds.append(rng)
    query = {"$and": conds} if conds else {}
    return _page(TAX_ROWS, query, [("receivedDate", -1), ("entryNumber", 1), ("_id", 1)], page, page_size)


@sop7501_router.get("/bill-rows", summary="7501核对：税单及清关费账单登记（同一申报号 + Entry 一组一行）")
def bill_rows(
    request: Request,
    q: str = "",
    result: str = Query("", description="✓ / 待核 / ❌"),
    resolved: str = Query("", description="open 未结案 / resolved 已结案"),
    date_from: Optional[str] = Query(None, alias="dateFrom"),
    date_to: Optional[str] = Query(None, alias="dateTo"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500, alias="pageSize"),
):
    _user(request)
    conds: List[Dict[str, Any]] = []
    if q.strip():
        conds.append(_contains(q, ["mawb", "entryNumber", "invoiceNo", "attachmentName"]))
    if result:
        if result not in BILL_RESULTS:
            raise HTTPException(status_code=400, detail="核对结果只能是 ✓、待核、❌")
        conds.append({"checkResult": result})
    if resolved == "open":
        conds.append({"resolved": {"$ne": True}})
    elif resolved == "resolved":
        conds.append({"resolved": True})
    rng = _day_range("invoiceDate", date_from, date_to)
    if rng:
        conds.append(rng)
    query = {"$and": conds} if conds else {}
    # 同一申报号 + Entry 的原账单、贷项、补开按净额一起核对（SOP 第 3 步），表格一组一行；
    # 组内任一张单据符合条件，整组列出
    facet = list(db[BILL_ROWS].aggregate([
        {"$match": query},
        {"$group": {"_id": "$chainKey", "chainDate": {"$max": "$chainDate"}, "baseNo": {"$first": "$baseNo"},
                    "entryNumber": {"$first": "$entryNumber"}}},
        {"$sort": {"chainDate": -1, "baseNo": -1, "entryNumber": 1, "_id": 1}},
        {"$facet": {"total": [{"$count": "n"}], "keys": [{"$skip": (page - 1) * page_size}, {"$limit": page_size}]}},
    ]))[0]
    total = facet["total"][0]["n"] if facet["total"] else 0
    keys = [k["_id"] for k in facet["keys"]]
    rows: Dict[str, List[Dict[str, Any]]] = {k: [] for k in keys}
    for d in db[BILL_ROWS].find({"chainKey": {"$in": keys}}, ROW_HIDDEN).sort([("chainSeq", 1), ("_id", 1)]):
        d["id"] = d.pop("_id")
        rows[d["chainKey"]].append(d)
    items = [_chain_item(rows[k]) for k in keys if rows[k]]
    # 每组带上同一 Entry 在税单登记表里的 7501（含非接受版本、草稿），页面上直接对照，不用切到税单表
    entries = sorted({it["entryNumber"] for it in items if it.get("entryNumber")})
    by_entry: Dict[str, List[Dict[str, Any]]] = {}
    if entries:
        cursor = db[TAX_ROWS].find({"entryNumber": {"$in": entries}}, TAX_MATCH_FIELDS).sort([("receivedDate", 1), ("_id", 1)])
        for t in cursor:
            t["id"] = t.pop("_id")
            by_entry.setdefault(t["entryNumber"], []).append(t)
    for it in items:
        it["taxRows"] = by_entry.get(it.get("entryNumber") or "", [])
    return {"items": items, "total": total, "page": page, "pageSize": page_size}


# 一组一行时，金额列显示整组净额（字段名与单据行相同）
NET_COLUMNS = (
    "mpf", "hmf", "cottonFee", "duty", "tax", "customsClearance", "customsDutyAndFees", "total",
    "laceyAct", "tscaFee", "fdaFee", "examHandling", "otherServiceFees",
)
BLANK_WHEN_ZERO = {"mpf", "hmf", "cottonFee", "laceyAct", "tscaFee", "fdaFee", "examHandling"}
# 整组共用的字段（组内各单据相同），取自组内最后一张
CHAIN_FIELDS = (
    "chainKey", "baseNo", "entryNumber", "checkResult", "resolved", "resolutionStale", "resolution", "chainSize",
    "chainDate", "chainNetGov", "chainNetService", "chainNetDuty", "chainNetTax", "chainNetOther", "comparedWith7501",
    "inquiryDraft",
)


def _chain_item(docs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """一组单据（原账单、贷项、补开…，按组内顺序）合成表格的一行：整组字段 + 净额 + 组内单据明细。"""
    head = next((d for d in docs if d.get("isChainHead")), docs[-1])
    item: Dict[str, Any] = {k: head.get(k) for k in CHAIN_FIELDS}
    item["id"] = head.get("chainKey") or head["id"]
    item["chainSize"] = len(docs)
    item["mawb"] = next((d["mawb"] for d in reversed(docs) if d.get("mawb")), "")
    # 开票日期：组内最后一张有日期的单据
    item["invoiceDateRaw"] = next((d["invoiceDateRaw"] for d in reversed(docs) if d.get("invoiceDateRaw")), "")
    if len(docs) == 1:
        d = docs[0]
        item.update({k: d.get(k) for k in NET_COLUMNS})
        item.update(invoiceNo=d.get("invoiceNo"), docRole=d.get("docRole"), fileId=d.get("fileId"),
                    attachmentName=d.get("attachmentName"), diffNote=d.get("diffNote"))
    else:
        net = head.get("chainNet") or {}
        effective = [d for d in docs if d.get("docRole") != "同号旧份"]
        for k in NET_COLUMNS:
            # 旧数据没有整组净额时，按组内单据相加（下一次运行后就有净额）
            v = net.get(k, round(sum(d.get(k) or 0 for d in effective), 2))
            # 与单张账单一致：没有这项费用的列留空
            item[k] = None if k in BLANK_WHEN_ZERO and not v else v
        item.update(invoiceNo=item["baseNo"], docRole=None, fileId=None, attachmentName=None,
                    diffNote=head.get("chainNote") or head.get("diffNote"))
    item["docs"] = docs
    return item


@sop7501_router.get("/logs", summary="7501核对：运行记录与拦截日志")
def logs(
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100, alias="pageSize"),
):
    _user(request)
    total = db[RUNS].count_documents({})
    runs = db[RUNS].find({}).sort("startedAt", -1).skip((page - 1) * page_size).limit(page_size)
    state = db[STATE].find_one({"_id": "state"}, {"auditEvents": 1}) or {}
    return {
        "runs": [_run_public(r) for r in runs],
        "total": total,
        "page": page,
        "pageSize": page_size,
        # 当前核对结果对应的处理说明（草稿过滤、同金额合并、多版本分叉、重复账单、跳过的 PDF）
        "events": state.get("auditEvents") or [],
        "excludedFiles": [
            {
                "fileId": f["_id"], "name": f.get("name"), "reason": f.get("excludedReason"),
                "by": f.get("excludedBy"), "at": service.iso(f.get("excludedAt")),
            }
            for f in db[FILES].find({"excluded": True}, {"name": 1, "excludedReason": 1, "excludedBy": 1, "excludedAt": 1})
            .sort("excludedAt", -1).limit(500)
        ],
    }


@sop7501_router.get("/file", summary="7501核对：查看 PDF")
def get_file(request: Request, file_id: str, marks: bool = Query(False, description="用红框标出识别内容")):
    _user(request)
    if not FILE_ID_RE.match(file_id or ""):
        raise HTTPException(status_code=400, detail="文件 ID 不正确")
    doc = db[FILES].find_one({"_id": file_id}, {"name": 1})
    if not doc:
        raise HTTPException(status_code=404, detail="文件不存在")
    path = service.pdf_path(file_id)
    if path is None:
        # 升级前下载、还没存进 MongoDB 的 PDF 只在原来那个后端目录里
        raise HTTPException(
            status_code=404,
            detail=f"PDF 还没有存进 MongoDB，本后端的文件目录 {service.FILE_DIR} 里也没有（记录还在）。"
                   "请在存有 PDF 的后端目录运行一次 python -m app.sop7501.migrate_pdfs，或重新上传这个 PDF",
        )
    if marks:
        # 按识别逻辑再识别一遍，在实际读取的位置画红框；只在内存里生成，不改原文件。标注出错时返回原文件
        try:
            data, _, _ = pdf_parser.mark_pdf(str(path))
            return Response(
                content=data,
                media_type="application/pdf",
                headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
            )
        except Exception as e:  # noqa: BLE001
            logger.warning(f"7501 核对：PDF 标注识别位置失败，返回原文件 {doc.get('name')}: {e}")
    return FileResponse(
        path,
        media_type="application/pdf",
        filename=doc.get("name") or f"{file_id}.pdf",
        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
    )


@sop7501_router.post("/run", summary="7501核对：立即执行")
def run_now(request: Request):
    user = _user(request)
    if not service.start_run("manual", user, fetch_email=True):
        raise HTTPException(status_code=409, detail="正在运行中，请稍后刷新查看结果")
    return {"started": True}


@sop7501_router.post("/upload", summary="7501核对：上传 PDF")
def upload(request: Request, files: List[UploadFile] = File(...)):
    user = _user(request)
    if not files:
        raise HTTPException(status_code=400, detail="请选择 PDF 文件")
    if len(files) > MAX_UPLOAD_FILES:
        raise HTTPException(status_code=400, detail=f"一次最多上传 {MAX_UPLOAD_FILES} 个文件")
    results = []
    stored = False
    for f in files:
        name = mailbox.safe_filename(f.filename or "upload.pdf")
        data = f.file.read(MAX_UPLOAD_SIZE + 1)
        if len(data) > MAX_UPLOAD_SIZE:
            results.append({"name": name, "kind": "rejected", "error": f"文件超过 {MAX_UPLOAD_SIZE // 1024 // 1024}MB"})
            continue
        if not data.startswith(b"%PDF"):
            results.append({"name": name, "kind": "rejected", "error": "不是 PDF 文件"})
            continue
        if not name.lower().endswith(".pdf"):
            name += ".pdf"
        fid, created = service.store_pdf(data, name, "upload", uploaded_by=user)
        stored = True
        doc = db[FILES].find_one({"_id": fid})
        # 新文件、旧版本识别结果，或之前识别失败 / 文件丢失的：重新识别（重新上传就是手动重试）
        if doc.get("parserVersion", 0) < service.PARSER_VERSION or doc.get("kind") == "error" or doc.get("fileMissing"):
            db[FILES].update_one({"_id": fid}, {"$set": {"parseAttempts": 0}})
            doc["parseAttempts"] = 0
            summary = service.parse_stored_file(doc)
        else:
            summary = service.file_summary(doc)
        results.append({**summary, "new": created})
    # 重新核对在后台进行；正在运行时，那次运行结束后会自动再核对一次
    started = service.start_run("upload", user, fetch_email=False) if stored else False
    return {"files": results, "rebuildStarted": started}


class ReviewBody(BaseModel):
    action: str
    chainKey: Optional[str] = None
    entryNumber: Optional[str] = None
    fileId: Optional[str] = None
    note: Optional[str] = None


@sop7501_router.post("/review", summary="7501核对：人工处理（结案、确认版本、作废文件）")
def review(request: Request, body: ReviewBody):
    user = _user(request)
    field = REVIEW_ACTIONS.get(body.action)
    if not field:
        raise HTTPException(status_code=400, detail="未知操作")
    value = (getattr(body, field) or "").strip()
    if (
        not value
        or (field == "fileId" and not FILE_ID_RE.match(value))
        or (field == "entryNumber" and not ENTRY_RE.match(value))
        or len(value) > 200
    ):
        raise HTTPException(status_code=400, detail="参数不正确")
    if body.action == "confirm_version" and not FILE_ID_RE.match(body.fileId or ""):
        raise HTTPException(status_code=400, detail="请选择要确认的 7501 文件")
    try:
        return service.apply_review(
            body.action, user,
            chain_key=value if field == "chainKey" else None,
            entry_number=value if field == "entryNumber" else None,
            file_id=body.fileId,
            note=body.note,
        )
    except service.ReviewError as e:
        raise HTTPException(status_code=400, detail=str(e))
