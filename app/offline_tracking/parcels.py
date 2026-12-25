"""读取 MongoDB 里的单号数据（只读）。

集合默认 offline_tracking_parcels，可用环境变量 OFFLINE_TRACKING_COLLECTION 改。一个子单号一条文档，
由 mingteng 目录下的脚本直接写入（_id 即子单号），本模块用到的字段：
    mingteng_order_export.py      供应商、子单号、订单号、客户单号、主单号、承运商、渠道名称、
                                  订单创建时间（YYYY-MM-DD HH:MM:SS，按它分月份）
    track123_query.py / recheck   是否上线、路由查询状态、状态名称、最新轨迹、最新轨迹时间、轨迹
    official_track_screenshot.py  抓取状态、官网状态、抓取时间、备注
没有「是否上线」字段时按「路由查询状态」判断。
"""
import math
import os
import re
from typing import Any, Dict, List

from app.db_mongo import db

# 未上线：承运商只收到电子订单（还没揽收），或查不到轨迹
OFFLINE_STATUSES = ("INFO_RECEIVED", "NO_RECORD")
# 查过了但没有结果：不能算已上线，页面上单独列为「状态未知」，避免漏单
NO_RESULT_STATUSES = ("", "未查到结果", "INIT")
SEARCH_FIELDS = ("子单号", "订单号", "客户单号", "主单号")
MAX_KEYWORDS = 200

FIELDS = (
    "子单号", "订单号", "客户单号", "主单号", "供应商", "承运商", "渠道名称",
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


# 路由状态的查询条件，三类互不重叠、合起来是全部，判断规则与 route_state() 一致
_OFFLINE = {"$or": [
    {"是否上线": "未上线"},
    {"是否上线": {"$in": [None, ""]}, "路由查询状态": {"$in": list(OFFLINE_STATUSES)}},
]}
_NO_RESULT = {"路由查询状态": {"$in": [None, *NO_RESULT_STATUSES]}}
STATE_FILTERS = {
    "offline": _OFFLINE,
    "online": {"$nor": [_OFFLINE, _NO_RESULT]},
    "noresult": {"$and": [_NO_RESULT, {"$nor": [_OFFLINE]}]},
}


def route_state(row: Dict[str, Any]) -> str:
    if row["是否上线"] == "未上线" or (not row["是否上线"] and row["路由查询状态"] in OFFLINE_STATUSES):
        return "offline"
    return "noresult" if row["路由查询状态"] in NO_RESULT_STATUSES else "online"


def base_filters(month: str, carrier: str, supplier: str, keyword: str) -> List[Dict[str, Any]]:
    """除路由状态外的筛选条件。month 须先校验为 YYYY-MM 或空。

    keyword 只有一个词时按包含匹配；一次贴了多个单号时按整个单号匹配。
    """
    filters: List[Dict[str, Any]] = [{"子单号": {"$nin": [None, ""]}}]
    if month:
        filters.append({"订单创建时间": {"$regex": f"^{month}"}})
    if supplier:
        filters.append({"供应商": supplier})
    if carrier:
        filters.append({"承运商": {"$regex": f"^{re.escape(carrier)}$", "$options": "i"}})
    words = [w for w in re.split(r"[\s,，;；]+", keyword) if w]
    if len(words) == 1:
        pattern = {"$regex": re.escape(words[0]), "$options": "i"}
        filters.append({"$or": [{name: pattern} for name in SEARCH_FIELDS]})
    elif words:
        values = words[:MAX_KEYWORDS]
        values += [w.upper() for w in values]
        filters.append({"$or": [{name: {"$in": values}} for name in SEARCH_FIELDS]})
    return filters


def suppliers() -> List[str]:
    return sorted(v for v in collection().distinct("供应商") if v)


def count(filters: List[Dict[str, Any]]) -> int:
    return collection().count_documents({"$and": filters})


def export_rows(filters: List[Dict[str, Any]], limit: int) -> List[Dict[str, str]]:
    """导出截图用：只取给压缩包分目录需要的字段。"""
    names = ("子单号", "供应商", "承运商", "订单创建时间")
    pipeline = [
        {"$match": {"$and": filters}},
        {"$limit": limit},
        {"$project": {name: 1 for name in names}},
    ]
    return [{name: text(doc.get(name)) for name in names} for doc in collection().aggregate(pipeline)]


def count_states(filters: List[Dict[str, Any]]) -> Dict[str, int]:
    coll = collection()
    counts = {key: coll.count_documents({"$and": [*filters, cond]}) for key, cond in STATE_FILTERS.items()}
    counts["all"] = sum(counts.values())
    return counts


def page_rows(filters: List[Dict[str, Any]], order: str, skip: int, limit: int) -> List[Dict[str, Any]]:
    """按下单时间排序取一页；同一订单的子单号排在一起。"""
    pipeline = [
        {"$match": {"$and": filters}},
        {"$sort": {"订单创建时间": 1 if order == "asc" else -1, "订单号": 1, "_id": 1}},
        {"$skip": skip},
        {"$limit": limit},
        {"$project": {name: 1 for name in (*FIELDS, "轨迹")}},
    ]
    rows = []
    for doc in collection().aggregate(pipeline, allowDiskUse=True):
        row: Dict[str, Any] = {name: text(doc.get(name)) for name in FIELDS}
        row["轨迹"] = doc["轨迹"] if isinstance(doc.get("轨迹"), list) else []
        rows.append(row)
    return rows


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
