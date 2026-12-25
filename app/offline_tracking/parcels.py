"""读取 MongoDB 里的单号数据（只读）。

集合默认 offline_tracking_parcels，可用环境变量 OFFLINE_TRACKING_COLLECTION 改。一个子单号一条文档，
由 mingteng 目录下的脚本直接写入（_id 即子单号），本模块用到的字段：
    mingteng_order_export.py      子单号、订单号、客户单号、主单号、承运商、渠道名称、
                                  订单创建时间（YYYY-MM-DD HH:MM:SS，按它分月份）
    track123_query.py / recheck   是否上线、路由查询状态、状态名称、最新轨迹、最新轨迹时间
    official_track_screenshot.py  抓取状态、官网状态、抓取时间、备注
没有「是否上线」字段时按「路由查询状态」判断。
"""
import math
import os
from typing import Any, Dict, List

from app.db_mongo import db

# 未上线：承运商只收到电子订单（还没揽收），或查不到轨迹
OFFLINE_STATUSES = ("INFO_RECEIVED", "NO_RECORD")
# 查过了但没有结果：不能算已上线，页面上单独列为「状态未知」，避免漏单
NO_RESULT_STATUSES = ("", "未查到结果", "INIT")

FIELDS = (
    "子单号", "订单号", "客户单号", "主单号", "承运商", "渠道名称",
    "是否上线", "路由查询状态", "状态名称", "最新轨迹", "最新轨迹时间", "订单创建时间",
    "抓取状态", "官网状态", "抓取时间", "备注",
)


def collection():
    return db[os.getenv("OFFLINE_TRACKING_COLLECTION") or "offline_tracking_parcels"]


def text(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        if math.isnan(v):  # pandas 写入的空单元格
            return ""
        if v.is_integer():
            v = int(v)  # FedEx 单号是纯数字
    return str(v).strip()


def offline(row: Dict[str, str]) -> bool:
    if row["是否上线"]:
        return row["是否上线"] == "未上线"
    return row["路由查询状态"] in OFFLINE_STATUSES


def listed(row: Dict[str, str]) -> bool:
    """页面要列出的单号：未上线，或者没查到结果。"""
    return offline(row) or row["路由查询状态"] in NO_RESULT_STATUSES


def month_rows(month: str) -> List[Dict[str, str]]:
    """某个月的全部单号，按子单号去重。month 须先校验为 YYYY-MM。"""
    projection = {name: 1 for name in FIELDS}
    rows: Dict[str, Dict[str, str]] = {}
    for doc in collection().find({"订单创建时间": {"$regex": f"^{month}"}}, projection).sort("_id", 1):
        row = {name: text(doc.get(name)) for name in FIELDS}
        if row["子单号"]:
            rows[row["子单号"]] = row
    return list(rows.values())


def month_stats() -> List[Dict[str, Any]]:
    """各月份的单号数和未上线数，新月份在前。"""
    pipeline = [
        {"$match": {"子单号": {"$nin": [None, ""]}}},
        {"$sort": {"_id": 1}},
        {"$group": {
            "_id": "$子单号",
            "created": {"$last": "$订单创建时间"},
            "online": {"$last": "$是否上线"},
            "status": {"$last": "$路由查询状态"},
        }},
        {"$group": {
            "_id": {"$substrCP": [{"$ifNull": ["$created", ""]}, 0, 7]},
            "total": {"$sum": 1},
            "offline": {"$sum": {"$cond": [{"$or": [
                {"$eq": ["$online", "未上线"]},
                {"$and": [
                    {"$in": [{"$ifNull": ["$online", ""]}, [""]]},
                    {"$in": ["$status", list(OFFLINE_STATUSES)]},
                ]},
            ]}, 1, 0]}},
        }},
        {"$match": {"_id": {"$regex": r"^\d{4}-\d{2}$"}}},
        {"$sort": {"_id": -1}},
    ]
    return [{"month": r.pop("_id"), **r} for r in collection().aggregate(pipeline, allowDiskUse=True)]
