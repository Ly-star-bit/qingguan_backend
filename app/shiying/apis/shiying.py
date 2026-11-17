"""时颖报关资料上传：上传 zip 后在后台按合同协议号分组上传到时颖供应商平台。

不需要登录，任何人都能使用（/api/shiying/* 在 app/middleware.py 的 EXCLUDED_PATHS 里放行）。
因此接口只接受压缩包本身：不能指定合同协议号，也不能覆盖平台上已上传的资料；
任务只能凭上传时返回的任务 ID 查询。
"""
import re
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import PurePath

from fastapi import APIRouter, File, HTTPException, Query, Request, UploadFile

from app.db_mongo import db
from app.shiying.jobs import JOBS, PENDING, enqueue, ensure_worker, zip_path
from app.shiying.vps_login import FILE_DIR

shiying_router = APIRouter(prefix="/shiying", tags=["时颖报关资料上传"])

# 一票 4 个 PDF 约 4MB，50MB 约 10 票；月底汇总等大包用命令行脚本或拆成几个包上传
MAX_ZIP_SIZE = 50 * 1024 * 1024
MAX_PENDING = 30  # 排队中的任务上限，防止被刷
MAX_QUERY_IDS = 100
JOB_ID_RE = re.compile(r"^[0-9a-f]{32}$")
FILE_FIELDS = ("type", "label", "fileName", "status", "message")
GROUP_FIELDS = ("contractNo", "customsDeclareCode", "status", "message", "missing")


def _iso(v):
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=timezone.utc)).isoformat()
    return v


def _public(job: dict, position: int | None = None) -> dict:
    """返回给页面的内容：不含平台文件地址、提交值、上传人 IP。"""
    return {
        "id": job["_id"],
        "zipName": job.get("zipName"),
        "size": job.get("size"),
        "status": job.get("status"),
        "error": job.get("error") or "",
        "createdAt": _iso(job.get("createdAt")),
        "startedAt": _iso(job.get("startedAt")),
        "finishedAt": _iso(job.get("finishedAt")),
        "queuePosition": position,
        "ignored": job.get("ignored") or [],
        "unresolved": job.get("unresolved") or [],
        "groups": [
            {
                **{k: g.get(k) for k in GROUP_FIELDS},
                "files": [{k: f.get(k) for k in FILE_FIELDS} for f in g.get("files") or []],
            }
            for g in job.get("groups") or []
        ],
    }


def _save_upload(file: UploadFile, dest) -> int:
    size = 0
    with open(dest, "wb") as out:
        while chunk := file.file.read(1024 * 1024):
            size += len(chunk)
            if size > MAX_ZIP_SIZE:
                break
            out.write(chunk)
    return size


@shiying_router.post("/upload", summary="上传报关资料压缩包（免登录，后台处理）")
def upload(request: Request, file: UploadFile = File(..., description="zip 压缩包")):
    name = PurePath((file.filename or "").replace("\\", "/")).name
    if not name.lower().endswith(".zip"):
        raise HTTPException(400, "请上传 .zip 压缩包")
    ensure_worker()
    if db[JOBS].count_documents({"status": {"$in": list(PENDING)}}) >= MAX_PENDING:
        raise HTTPException(429, "排队的任务太多，请等前面的处理完再上传")

    job_id = uuid.uuid4().hex
    FILE_DIR.mkdir(parents=True, exist_ok=True)
    dest = zip_path(job_id)
    size = _save_upload(file, dest)
    if size > MAX_ZIP_SIZE:
        dest.unlink(missing_ok=True)
        raise HTTPException(413, f"压缩包超过 {MAX_ZIP_SIZE // 1024 // 1024}MB，请拆成几个包上传")
    if not zipfile.is_zipfile(dest):
        dest.unlink(missing_ok=True)
        raise HTTPException(400, f"{name} 不是有效的 zip 压缩包")

    forwarded = request.headers.get("x-forwarded-for", "")
    job = {
        "_id": job_id,
        "zipName": name,
        "size": size,
        "status": "queued",
        "createdAt": datetime.now(timezone.utc),
        "ip": forwarded.split(",")[0].strip() or (request.client.host if request.client else ""),
        "groups": [],
    }
    db[JOBS].insert_one(job)
    enqueue(job_id)
    return _public(job, _position(job))


def _position(job: dict) -> int | None:
    """排队中的任务前面还有几个（含正在处理的）。"""
    if job.get("status") != "queued":
        return None
    return db[JOBS].count_documents({"status": {"$in": list(PENDING)}, "createdAt": {"$lt": job["createdAt"]}})


@shiying_router.get("/jobs", summary="查询上传任务的进度和结果（免登录，按任务 ID）")
def get_jobs(ids: str = Query(..., description="任务 ID，多个用逗号分隔")):
    ensure_worker()
    wanted = [i for i in dict.fromkeys(x.strip().lower() for x in ids.split(",")) if JOB_ID_RE.match(i)]
    if not wanted:
        return {"jobs": []}
    if len(wanted) > MAX_QUERY_IDS:
        raise HTTPException(400, f"一次最多查询 {MAX_QUERY_IDS} 个任务")
    found = {j["_id"]: j for j in db[JOBS].find({"_id": {"$in": wanted}})}
    return {"jobs": [_public(found[i], _position(found[i])) for i in wanted if i in found]}
