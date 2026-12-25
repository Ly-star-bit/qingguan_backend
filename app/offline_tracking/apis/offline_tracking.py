"""未上线单号查看页面（/business/offline_tracking）的接口，全部只读。

单号数据读 MongoDB（见 app/offline_tracking/parcels.py），官网截图读本地文件夹（见 app/offline_tracking/shots.py）。
接口权限由 Casbin 控制，角色见 app/offline_tracking/setup_roles.py。
"""
import re
from typing import Any, Dict

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse

from app.offline_tracking import parcels
from app.offline_tracking import shots as shot_files

offline_tracking_router = APIRouter(prefix="/offline_tracking", tags=["未上线单号"])

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
TN_RE = re.compile(r"^[0-9A-Za-z\-]{6,40}$")
ONLINE_OFFICIAL = ("已送达", "运输中", "派送中", "异常")  # 与截图脚本的官网状态一致


def _user(request: Request) -> str:
    username = (getattr(request.state, "user", None) or {}).get("sub")
    if not username:
        raise HTTPException(status_code=401, detail="请先登录")
    return username


@offline_tracking_router.get("/months", summary="未上线单号：月份列表")
def months(request: Request):
    _user(request)
    return {"items": parcels.month_stats()}


def _state(row: Dict[str, str], image, failed) -> str:
    """页面上的状态：以官网截图为准，没有截图时说明原因。"""
    if not parcels.offline(row):
        return "noresult"
    if image:
        if row["抓取状态"] != "成功":
            return "shot"  # 手动放进文件夹的截图，没有官网状态
        official = row["官网状态"]
        if official in ONLINE_OFFICIAL:
            return "online"
        return {"未上线": "offline", "查询不到": "notfound"}.get(official, "unknown")
    return "failed" if row["抓取状态"] == "失败" or failed else "none"


def _item(row: Dict[str, str], shots: shot_files.Shots) -> Dict[str, Any]:
    tn = row["子单号"]
    image = shots.images.get(tn)
    failed = None if image else shots.failed.get(tn)
    return {
        "tn": tn,
        "carrier": row["承运商"].upper(),
        "channel": row["渠道名称"],
        "trackStatusName": row["状态名称"],
        "latestDesc": row["最新轨迹"],
        "latestTime": row["最新轨迹时间"],
        "state": _state(row, image, failed),
        "official": row["官网状态"] if image else "",
        "shotTime": row["抓取时间"],
        "note": "" if image else row["备注"],
        "image": "result" if image else "failed" if failed else None,
    }


@offline_tracking_router.get("/list", summary="未上线单号：按主单号分组查看")
def parcel_list(request: Request, month: str):
    _user(request)
    if not MONTH_RE.match(month):
        raise HTTPException(status_code=400, detail="月份格式应为 YYYY-MM")
    rows = parcels.month_rows(month)
    shots = shot_files.scan()
    groups: Dict[tuple, Dict[str, Any]] = {}
    for row in sorted(filter(parcels.listed, rows), key=lambda r: (r["主单号"], r["订单号"], r["子单号"])):
        # 按主单号分组；没有主单号的按订单号分组
        key = ("m", row["主单号"]) if row["主单号"] else ("o", row["订单号"])
        group = groups.setdefault(
            key, {"key": ":".join(key), "mainNo": row["主单号"], "orders": [], "customs": [], "items": []})
        for name, value in (("orders", row["订单号"]), ("customs", row["客户单号"])):
            if value and value not in group[name]:
                group[name].append(value)
        group["items"].append(_item(row, shots))
    root = shot_files.shot_dir()
    # 整组都是「状态未知」的排在后面，打开页面先看到确实未上线的
    ordered = sorted(groups.values(), key=lambda g: all(i["state"] == "noresult" for i in g["items"]))
    return {
        "groups": ordered,
        "total": len(rows),
        "shotDir": str(root),
        "shotDirExists": root.is_dir(),
    }


@offline_tracking_router.get("/screenshot", summary="未上线单号：查看官网截图")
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
