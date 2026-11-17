"""时颖报关资料上传的后台任务。

每个上传的 zip 是一个任务，存在 shiying_upload_jobs 集合里，压缩包暂存在 file/shiying/<任务ID>.zip。
后台只有一个线程按上传顺序逐个处理（共用一个时颖平台登录会话）；处理完删除暂存的压缩包。
服务重启后，第一次调用接口时把没处理完的任务重新排队；已上传的资料会自动跳过，重跑不会重复上传。
"""
from __future__ import annotations

import queue
import threading
import traceback
import zipfile
from datetime import datetime, timezone

from loguru import logger

from app.db_mongo import db
from app.shiying.customs_upload import DOC_TYPES, FileResult, process_group, scan_zip
from app.shiying.vps_login import FILE_DIR, client_from_env

JOBS = "shiying_upload_jobs"
PENDING = ("queued", "processing")
MAX_GROUPS = 1000  # 一个压缩包最多多少票（接口免登录，防止一个包触发大量平台查询；月底汇总包约 350 票）

_queue: "queue.Queue[str]" = queue.Queue()
_lock = threading.Lock()
_started = False
_client = None


def zip_path(job_id: str):
    return FILE_DIR / f"{job_id}.zip"


def ensure_worker() -> None:
    """启动后台线程；第一次启动时把上次没处理完的任务重新排队。"""
    global _started
    with _lock:
        if _started:
            return
        # 查询或启动失败时 _started 保持 False，下次调用接口再试
        pending = [j["_id"] for j in db[JOBS].find({"status": {"$in": list(PENDING)}}, {"_id": 1}).sort("createdAt", 1)]
        threading.Thread(target=_run, name="shiying-upload", daemon=True).start()
        _started = True
        for job_id in pending:
            _queue.put(job_id)


def enqueue(job_id: str) -> None:
    ensure_worker()
    _queue.put(job_id)


def _now():
    return datetime.now(timezone.utc)


def _run() -> None:
    # 任何异常都不能让循环退出，否则后台线程没了，之后上传的任务一直排队
    while True:
        job_id = _queue.get()
        try:
            _process(job_id)
        except Exception as e:  # noqa: BLE001
            logger.error(f"时颖报关资料上传任务 {job_id} 出错: {traceback.format_exc()}")
            try:
                _fail(job_id, f"处理出错：{e}")
            except Exception:  # noqa: BLE001
                logger.error(f"时颖报关资料上传任务 {job_id} 标记失败出错: {traceback.format_exc()}")
        finally:
            try:
                _cleanup(job_id)
            except Exception:  # noqa: BLE001
                logger.error(f"时颖报关资料上传任务 {job_id} 清理出错: {traceback.format_exc()}")
            _queue.task_done()


def _cleanup(job_id: str) -> None:
    """任务结束后删除暂存的压缩包（要在压缩包关闭之后，Windows 下打开中的文件删不掉）。"""
    job = db[JOBS].find_one({"_id": job_id}, {"status": 1})
    if job and job.get("status") in PENDING:
        return
    try:
        zip_path(job_id).unlink(missing_ok=True)
    except OSError as e:
        logger.warning(f"删除暂存压缩包失败 {job_id}: {e}")


def _fail(job_id: str, message: str) -> None:
    """整个压缩包处理不了：任务和其中还没出结果的分组都标记为失败。"""
    job = db[JOBS].find_one({"_id": job_id}) or {}
    groups = job.get("groups") or []
    for g in groups:
        if g.get("status") in ("pending", "processing"):
            g["status"], g["message"] = "failed", message
    db[JOBS].update_one(
        {"_id": job_id},
        {"$set": {"status": "error", "error": message, "groups": groups, "finishedAt": _now()}},
    )


def _get_client():
    global _client
    if _client is None:
        _client = client_from_env()
    return _client


def _pending_group(g) -> dict:
    return {
        "contractNo": g.contract_no,
        "customsDeclareCode": None,
        "status": "pending",
        "message": g.error,
        "missing": [],
        "files": [FileResult(p.doc_type.code, p.doc_type.label, p.name).__dict__ for p in g.pdfs],
    }


def _process(job_id: str) -> None:
    job = db[JOBS].find_one({"_id": job_id})
    if not job or job.get("status") not in PENDING:
        return
    path = zip_path(job_id)
    if not path.exists():
        _fail(job_id, "暂存的压缩包不存在，请重新上传")
        return
    db[JOBS].update_one({"_id": job_id}, {"$set": {"status": "processing", "startedAt": _now()}})

    with zipfile.ZipFile(path) as zf:
        plan = scan_zip(zf, job.get("zipName") or "")
        groups = [_pending_group(g) for g in plan.groups]
        db[JOBS].update_one(
            {"_id": job_id},
            {"$set": {"groups": groups, "ignored": plan.ignored, "unresolved": plan.unresolved}},
        )
        if not groups:
            kw = "/".join(k for t in DOC_TYPES for k in t.keywords[:1])
            _fail(job_id, f"压缩包中没有能确定合同协议号的 PDF（文件名需包含合同协议号和资料类型：{kw}）")
            return
        if len(groups) > MAX_GROUPS:
            _fail(job_id, f"一个压缩包最多 {MAX_GROUPS} 票，这个包有 {len(groups)} 票，请分成几个包上传")
            return

        try:
            client = _get_client()
            client.ensure_login()
        except Exception as e:  # noqa: BLE001
            _fail(job_id, f"登录时颖平台失败：{e}")
            return

        # 按顺序逐组上传，每组完成后立即写回结果，页面上能看到哪一条已经成功
        for i, g in enumerate(plan.groups):
            db[JOBS].update_one({"_id": job_id}, {"$set": {f"groups.{i}.status": "processing"}})
            result = process_group(client, zf, g)
            logger.info(f"时颖报关资料上传 {job.get('zipName')} {g.contract_no}: {result['status']} {result['message']}")
            db[JOBS].update_one({"_id": job_id}, {"$set": {f"groups.{i}": result}})

    db[JOBS].update_one({"_id": job_id}, {"$set": {"status": "done", "finishedAt": _now()}})
