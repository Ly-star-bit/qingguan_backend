"""单号轨迹查询页面（/business/offline_tracking）的接口，全部只读。

单号数据读 MongoDB（见 app/offline_tracking/parcels.py），官网截图读本地文件夹（见 app/offline_tracking/shots.py）。
接口权限由 Casbin 控制，角色见 app/offline_tracking/setup_roles.py。
"""
import io
import re
import zipfile
from pathlib import Path
from typing import Any, Dict, Iterator, List, Tuple

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, StreamingResponse

from app.offline_tracking import parcels
from app.offline_tracking import shots as shot_files

offline_tracking_router = APIRouter(prefix="/offline_tracking", tags=["单号轨迹查询"])

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
TN_RE = re.compile(r"^[0-9A-Za-z\-]{6,40}$")
ONLINE_OFFICIAL = ("已送达", "运输中", "派送中", "异常")  # 与截图脚本的官网状态一致
OFFICIAL_FILTERS = {"offline": ["未上线"], "online": list(ONLINE_OFFICIAL), "notfound": ["查询不到"]}
SHOT_FILTERS = ("", "has", "none", "failed", *OFFICIAL_FILTERS)
MAX_EXPORT = 5000  # 一次最多打包的截图张数（每张约 200 KB，5000 张约 1 GB）


def _user(request: Request) -> str:
    username = (getattr(request.state, "user", None) or {}).get("sub")
    if not username:
        raise HTTPException(status_code=401, detail="请先登录")
    return username


@offline_tracking_router.get("/months", summary="单号轨迹查询：月份列表")
def months(request: Request):
    _user(request)
    return {"items": parcels.month_stats(), "suppliers": parcels.suppliers()}


def _shot_state(row: Dict[str, Any], image, failed) -> str:
    """官网截图这一列的状态；路由状态另算（parcels.route_state）。"""
    if image:
        if row["抓取状态"] != "成功":
            return "shot"  # 手动放进文件夹的截图，没有官网状态
        official = row["官网状态"]
        if official in ONLINE_OFFICIAL:
            return "online"
        return {"未上线": "offline", "查询不到": "notfound"}.get(official, "unknown")
    return "failed" if row["抓取状态"] == "失败" or failed else "none"


def _shot_filter(value: str, shots: shot_files.Shots) -> Dict[str, Any]:
    """按截图筛选。有没有图看文件夹，官网状态看数据库（与 _shot_state 一致）。"""
    images = list(shots.images)
    if value == "has":
        return {"_id": {"$in": images}}
    if value == "none":
        return {"_id": {"$nin": images}}
    if value == "failed":
        return {"_id": {"$nin": images}, "$or": [{"抓取状态": "失败"}, {"_id": {"$in": list(shots.failed)}}]}
    return {"_id": {"$in": images}, "抓取状态": "成功", "官网状态": {"$in": OFFICIAL_FILTERS[value]}}


def _events(events: List[Any]) -> List[Dict[str, str]]:
    text = parcels.text
    return [
        {
            "time": text(e.get("eventTime")),
            "address": text(e.get("address")),
            "detail": text(e.get("eventDetail") or e.get("desc")),
            "status": text(e.get("subStatusName") or e.get("mainStatusName")),
        }
        for e in events if isinstance(e, dict)
    ]


def _item(row: Dict[str, Any], shots: shot_files.Shots) -> Dict[str, Any]:
    tn = row["子单号"]
    image = shots.images.get(tn)
    failed = None if image else shots.failed.get(tn)
    return {
        "tn": tn,
        "supplier": row["供应商"],
        "carrier": row["承运商"].upper(),
        "channel": row["渠道名称"],
        "orderNo": row["订单号"],
        "customNo": row["客户单号"],
        "mainNo": row["主单号"],
        "createdAt": row["订单创建时间"],
        "routeState": parcels.route_state(row),
        "trackStatusName": row["状态名称"],
        "latestDesc": row["最新轨迹"],
        "latestTime": row["最新轨迹时间"],
        "events": _events(row["轨迹"]),
        "shotState": _shot_state(row, image, failed),
        "official": row["官网状态"] if image else "",
        "shotTime": row["抓取时间"],
        "note": "" if image else row["备注"],
        "image": "result" if image else "failed" if failed else None,
    }


def _filters(month: str, state: str, carrier: str, supplier: str, shot: str, keyword: str,
             shots: shot_files.Shots) -> List[Dict[str, Any]]:
    """列表和导出共用的筛选条件（不含路由状态，调用方按需再加 STATE_FILTERS）。"""
    if month != "all" and not MONTH_RE.match(month):
        raise HTTPException(status_code=400, detail="月份格式应为 YYYY-MM")
    if (state != "all" and state not in parcels.STATE_FILTERS) or carrier not in ("", "UPS", "FEDEX") \
            or shot not in SHOT_FILTERS:
        raise HTTPException(status_code=400, detail="筛选条件不对")
    filters = parcels.base_filters("" if month == "all" else month, carrier, supplier, keyword)
    if shot:
        filters.append(_shot_filter(shot, shots))
    return filters


@offline_tracking_router.get("/list", summary="单号轨迹查询：单号列表")
def parcel_list(
    request: Request,
    month: str = "all",
    state: str = "offline",
    carrier: str = "",
    supplier: str = Query("", max_length=50),
    shot: str = "",
    keyword: str = Query("", max_length=8000),
    order: str = "asc",
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
):
    _user(request)
    if order not in ("asc", "desc"):
        raise HTTPException(status_code=400, detail="筛选条件不对")
    shots = shot_files.scan()
    filters = _filters(month, state, carrier, supplier, shot, keyword, shots)
    counts = parcels.count_states(filters)  # 各状态页签上的数量
    if state != "all":
        filters.append(parcels.STATE_FILTERS[state])
    rows = parcels.page_rows(filters, order, (page - 1) * page_size, page_size)
    root = shot_files.shot_dir()
    return {
        "items": [_item(row, shots) for row in rows],
        "total": counts[state],
        "counts": counts,
        "shotCount": parcels.count([*filters, {"_id": {"$in": list(shots.images)}}]),
        "shotDir": str(root),
        "shotDirExists": root.is_dir(),
    }


class _ZipBuffer(io.RawIOBase):
    """给 zipfile 用的只写缓冲：写进来的数据随时取走发给浏览器，不在内存或磁盘里攒整个压缩包。"""

    def __init__(self):
        super().__init__()
        self._chunks: List[bytes] = []

    def writable(self) -> bool:
        return True

    def write(self, data) -> int:
        self._chunks.append(bytes(data))
        return len(data)

    def take(self) -> bytes:
        data = b"".join(self._chunks)
        self._chunks.clear()
        return data


def _zip_stream(files: List[Tuple[str, Path]]) -> Iterator[bytes]:
    buffer = _ZipBuffer()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
        for name, path in files:
            try:
                data = path.read_bytes()
            except OSError:
                continue  # 打包期间文件被移走
            archive.writestr(name, data)
            yield buffer.take()
    yield buffer.take()


def _zip_name(row: Dict[str, str], path: Path) -> str:
    """压缩包内路径：供应商/月份/承运商/原文件名。"""
    parts = (row["供应商"] or "未知供应商", row["订单创建时间"][:7] or "未知月份", row["承运商"].upper() or "其他")
    return "/".join([*(re.sub(r'[\\/:*?"<>|.]', "_", p) for p in parts), path.name])


@offline_tracking_router.get("/export", summary="单号轨迹查询：导出截图")
def export(
    request: Request,
    month: str = "all",
    state: str = "offline",
    carrier: str = "",
    supplier: str = Query("", max_length=50),
    shot: str = "",
    keyword: str = Query("", max_length=8000),
):
    """按列表当前的筛选条件（不分页）打包下载截图。抓取失败的现场图不导出。"""
    _user(request)
    shots = shot_files.scan()
    filters = _filters(month, state, carrier, supplier, shot, keyword, shots)
    if state != "all":
        filters.append(parcels.STATE_FILTERS[state])
    filters.append({"_id": {"$in": list(shots.images)}})
    rows = parcels.export_rows(filters, MAX_EXPORT + 1)
    if not rows:
        raise HTTPException(status_code=404, detail="当前条件下没有截图")
    if len(rows) > MAX_EXPORT:
        raise HTTPException(status_code=400, detail=f"截图超过 {MAX_EXPORT} 张，请按月份分开导出")
    files = []
    for row in sorted(rows, key=lambda r: r["子单号"]):
        path = shots.images[row["子单号"]]
        files.append((_zip_name(row, path), path))
    return StreamingResponse(
        _zip_stream(files),
        media_type="application/zip",
        headers={"Content-Disposition": 'attachment; filename="screenshots.zip"', "Cache-Control": "no-store"},
    )


@offline_tracking_router.get("/screenshot", summary="单号轨迹查询：查看官网截图")
def screenshot(request: Request, tn: str = Query(..., description="快递单号")):
    _user(request)
    if not TN_RE.match(tn):
        raise HTTPException(status_code=400, detail="快递单号格式不对")
    # 路径只从文件夹扫描结果里取，不接受前端传路径
    shots = shot_files.scan()
    path = shots.images.get(tn) or shots.failed.get(tn)
    if not path or not path.is_file():
        raise HTTPException(status_code=404, detail="截图文件不存在")
    media_type = "image/png" if path.suffix.lower() == ".png" else "image/jpeg"
    return FileResponse(path, media_type=media_type, headers={"Cache-Control": "no-store"})
