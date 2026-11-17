"""
时颖报关资料上传：解压 zip -> 按文件名里的“合同协议号”把 PDF 分组 -> 每组查询报关资料记录
                  -> 查到就上传该组的资料，查不到就提示。
由独立脚本 shiying_upload/customs_upload.py 移植而来；原脚本一个 zip 只能是一票，
这里同事会把多票的 PDF 打进同一个包，所以先分组，每组单独上传、单独出结果。

页面: 报关资料管理 / 报关资料列表 (js/26.*.js, 组件 CustomsDeclareDocumentFile)
每个文件的上传流程（与页面“上传资料”弹窗的接口调用一致）:
  1. POST /vps/oss-by-sts {bucket:"supplier", num:1, temp:false}   -> STS 临时凭证 + 目录前缀
  2. 上传到阿里云 OSS: key = <url[0]>/<文件名>
       fileUrl = https://<bucket>.oss-<regionId>.aliyuncs.com/<key>
  3. POST /vps/settlement/customs-declare-document/recognize   -> {systemValues, ...}
       平台保存流程的必经步骤，这里只用它拿 systemValues，不看 OCR 结果
  4. POST /vps/settlement/customs-declare-document/confirm
       {declareDocumentNo, customsDeclareCode, informationType, fileName, fileUrl,
        confirmedValues: 系统值(合同协议号取文件名)}  -> {syncStatus, syncErrorMessage}

资料类型 informationType: 10 海关报关单 / 31 放行通知书 / 32 报关委托协议 / 12 提单

分组规则：文件名去掉资料类型关键字后，6 位以上的字母数字串（中间可带 -）就是合同协议号（如 ZC9BRYKGMP报关单.pdf、SWIN470F44FFBD-BO1报关单.pdf）。
文件名里有多个这样的串时，依次用所在文件夹名、其他文件已确定的合同协议号、压缩包名、是否含字母来确定；
文件名里没有时用所在文件夹名。仍然确定不了的文件单独列出，不上传。
"""
from __future__ import annotations

import re
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import PurePosixPath

from app.shiying.vps_login import VPSClient

API = "/vps/settlement/customs-declare-document"
MAX_PDF_SIZE = 30 * 1024 * 1024  # 页面限制 30MB
# 合同协议号：字母数字，中间可以有连字符（如 SWIN470F44FFBD-BO1、GC-Aleumdr-261014KY），至少 6 位
TOKEN_RE = re.compile(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*")
SYSTEM_FILES = {"desktop.ini", "thumbs.db"}
# 路径里的日期：文件夹名开头常写 10.15，也可能是 2026.10.15
DATE_RE = re.compile(r"(?<![\d.])(?:(\d{4})\.)?(\d{1,2})\.(\d{1,2})(?![\d.])")


@dataclass(frozen=True)
class DocType:
    code: int
    label: str
    keywords: tuple[str, ...]  # 文件名关键字
    uploaded_field: str        # 列表行里的“是否已上传”字段
    fields: tuple[str, ...]    # 提交时 confirmedValues 的字段（页面常量）


# 顺序与页面详情一致：海关报关单 -> 放行通知书 -> 报关委托协议 -> 提单
DOC_TYPES = (
    DocType(10, "海关报关单", ("报关单",), "customsDeclarationUploaded",
            ("contractNo", "customsNo", "consignee", "shipper", "grossWeight", "packageCount")),
    DocType(31, "放行通知书", ("放行通知书", "放行通知", "放行单"), "releaseNoticeUploaded",
            ("customsNo",)),
    DocType(32, "报关委托协议", ("委托书", "委托协议", "代理报关委托"), "authorizationAgreementUploaded",
            ("customsNo",)),
    DocType(12, "提单", ("提单",), "billOfLadingUploaded",
            ("consignee", "shipper", "packageCount", "grossWeight")),
)
DOC_ORDER = [t.code for t in DOC_TYPES]


class CustomsUploadError(RuntimeError):
    pass


@dataclass
class PdfEntry:
    name: str               # 文件名（不含文件夹）
    path: str               # 压缩包内的完整路径
    info: zipfile.ZipInfo
    doc_type: DocType


@dataclass
class Group:
    contract_no: str
    pdfs: list[PdfEntry] = field(default_factory=list)
    error: str = ""         # 分组本身的问题（同一资料类型有多个文件且分不出先后）
    note: str = ""          # 提示（重复资料用了哪一份）


@dataclass
class ZipPlan:
    groups: list[Group]
    ignored: list[str]      # 不是 PDF，或文件名里看不出资料类型
    unresolved: list[str]   # 看不出合同协议号


@dataclass
class FileResult:
    type: int
    label: str
    fileName: str
    status: str = "pending"   # skipped / planned / confirmed / saved_sync_failed / failed
    message: str = ""
    fileUrl: str = ""
    confirmedValues: dict = field(default_factory=dict)
    syncStatus: str | None = None


# ----------------------------------------------------------------------------- zip
def _decode_zip_name(info: zipfile.ZipInfo) -> str:
    if info.flag_bits & 0x800:  # 已是 UTF-8
        return info.filename
    raw = info.filename.encode("cp437")
    for enc in ("utf-8", "gbk", "gb18030"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return info.filename


def _classify(name: str) -> DocType | None:
    hits = [t for t in DOC_TYPES if any(k in name for k in t.keywords)]
    return hits[0] if len(hits) == 1 else None


def _tokens(text: str) -> set[str]:
    return {t.upper() for t in TOKEN_RE.findall(text) if len(t) >= 6}


def _name_tokens(pdf: PdfEntry) -> set[str]:
    stem = pdf.name.rsplit(".", 1)[0]
    for k in pdf.doc_type.keywords:
        stem = stem.replace(k, " ")
    return _tokens(stem)


def _path_date(path: str) -> tuple[int | None, int, int] | None:
    """路径里离文件最近的日期 (年, 月, 日)，没写年份时年为 None；没有日期返回 None。"""
    for part in reversed(PurePosixPath(path).parts):
        for m in DATE_RE.finditer(part):
            y, mo, d = int(m.group(1)) if m.group(1) else None, int(m.group(2)), int(m.group(3))
            if 1 <= mo <= 12 and 1 <= d <= 31:
                return y, mo, d
    return None


def _recency(p: PdfEntry):
    """日期先后：用路径里的日期（没写年份按文件修改时间的年份），路径里没有日期就用文件修改日期；
    同一天再比文件修改时间。"""
    mtime = p.info.date_time
    pd = _path_date(p.path)
    day = (pd[0] or mtime[0], pd[1], pd[2]) if pd else tuple(mtime[:3])
    return day, mtime


def _content(p: PdfEntry):
    return p.info.CRC, p.info.file_size


def scan_zip(zf: zipfile.ZipFile, zip_name: str = "") -> ZipPlan:
    """只读目录，不解压内容：找出 PDF、判断资料类型、按合同协议号分组。"""
    pdfs: list[PdfEntry] = []
    ignored: list[str] = []
    for info in zf.infolist():
        if info.is_dir():
            continue
        full = _decode_zip_name(info).replace("\\", "/")
        name = PurePosixPath(full).name
        if full.startswith("__MACOSX/") or name.startswith(".") or name.lower() in SYSTEM_FILES:
            continue
        t = _classify(name) if name.lower().endswith(".pdf") else None
        if not t:
            ignored.append(full)
            continue
        pdfs.append(PdfEntry(name, full, info, t))

    zip_tokens = _tokens(zip_name.rsplit(".", 1)[0])
    names = {id(p): _name_tokens(p) for p in pdfs}
    # 文件名里只有一个候选串的，直接确定；用来帮其他文件在多个候选里挑
    known = {next(iter(s)) for s in names.values() if len(s) == 1}

    groups: dict[str, Group] = {}
    unresolved: list[str] = []
    for p in pdfs:
        cand = names[id(p)]
        dir_tokens = _tokens(str(PurePosixPath(p.path).parent))
        key = None
        if len(cand) == 1:
            key = next(iter(cand))
        elif not cand:
            # 文件名里没有，用最里层能确定的文件夹名
            for part in reversed(PurePosixPath(p.path).parts[:-1]):
                ts = _tokens(part)
                if len(ts) == 1:
                    key = next(iter(ts))
                    break
        else:
            # 最后才按“含字母”挑：日期等纯数字串（如 20261022）不会是合同协议号
            letters = {t for t in cand if any(ch.isalpha() for ch in t)}
            for hint in (dir_tokens, known, zip_tokens, letters):
                c = cand & hint
                if len(c) == 1:
                    key = next(iter(c))
                    break
        if key is None:
            unresolved.append(p.path)
            continue
        groups.setdefault(key, Group(key)).pdfs.append(p)

    for g in groups.values():
        g.pdfs.sort(key=lambda p: DOC_ORDER.index(p.doc_type.code))
        by_type: dict[str, list[PdfEntry]] = {}
        for p in g.pdfs:
            by_type.setdefault(p.doc_type.label, []).append(p)
        # 同一票的同一种资料有多份（如两个日期的文件夹各一份）：用日期最近的那份；
        # 内容一样的随便用哪份；日期也分不出先后、内容又不一样的才报错
        g.pdfs, dup, picked = [], [], []
        for label, ps in by_type.items():
            ps.sort(key=_recency, reverse=True)
            best = ps[0]
            latest = [p for p in ps if _recency(p) == _recency(best)]
            if len({_content(p) for p in latest}) > 1:
                dup.append(f"{label}（{'、'.join(p.path for p in latest)}）")
            elif any(_content(p) != _content(best) for p in ps):
                parent = str(PurePosixPath(best.path).parent)
                picked.append(best.path if parent == "." else parent)
            g.pdfs.append(best)
        if dup:
            g.error = f"同一资料类型有多个内容不同、分不出日期先后的文件：{'；'.join(dup)}"
        elif picked:
            g.note = f"有重复资料，已用日期最近的：{'、'.join(dict.fromkeys(picked))}"
    return ZipPlan(list(groups.values()), ignored, unresolved)


# ----------------------------------------------------------------------------- 接口
def _similar(client: VPSClient, contract_no: str) -> list[str]:
    """查不到时用号码的一部分再查，找出只差一两个字的合同协议号
    （如 -B01 写成了 -BO1、多打或打错一个字母）。只用于提示，查询出错时不提示。"""
    base = contract_no.split("-")[0]
    for key in dict.fromkeys([base, contract_no[:8], base[-6:]]):
        if len(key) < 6 or key == contract_no:
            continue
        try:
            r = client.post(f"{API}/page", json={"declareDocumentNo": key, "pageIndex": 1, "pageSize": 3}) or {}
        except Exception:  # noqa: BLE001
            return []
        found = [str(x.get("declareDocumentNo")) for x in (r.get("content") or [])][:3]
        if found:
            return found
    return []


def find_record(client: VPSClient, contract_no: str) -> dict:
    # 平台按“包含”查询、不区分大小写，这里只认完全相同的合同协议号
    r = client.post(f"{API}/page", json={"declareDocumentNo": contract_no, "pageIndex": 1, "pageSize": 100})
    found = (r or {}).get("content") or []
    rows = [x for x in found if str(x.get("declareDocumentNo", "")).upper() == contract_no.upper()]
    if not rows:
        similar = [str(x.get("declareDocumentNo")) for x in found[:3]] or _similar(client, contract_no)
        hint = f"（平台上相近的：{'、'.join(similar)}，请核对文件名）" if similar else ""
        raise CustomsUploadError(f"报关资料列表中查询不到合同协议号 {contract_no}{hint}")
    if len(rows) > 1:
        raise CustomsUploadError(f"合同协议号 {contract_no} 查询到 {len(rows)} 条记录")
    return rows[0]


def oss_upload(client: VPSClient, name: str, data: bytes) -> str:
    try:
        import oss2  # 只有这个功能用到，没装时不影响后端其他功能启动
    except ImportError:
        raise CustomsUploadError("后端缺少依赖 oss2，请在服务器上执行 pip install oss2 后重启后端")
    sts = client.post("/vps/oss-by-sts", json={"bucket": "supplier", "num": 1, "temp": False})
    region = f"oss-{sts['regionId']}"
    key = f"{sts['url'][0]}/{name}"
    auth = oss2.StsAuth(sts["accessKeyId"], sts["accessKeySecret"], sts["token"],
                        auth_version=oss2.AUTH_VERSION_4)
    bucket = oss2.Bucket(auth, f"https://{region}.aliyuncs.com", sts["bucket"],
                         region=sts["regionId"])
    res = bucket.put_object(key, data, headers={"Content-Type": "application/pdf"})
    if res.status != 200:
        raise CustomsUploadError(f"OSS 上传失败 status={res.status}")
    # 与前端拼接方式一致（文件名不做 URL 编码）
    return f"https://{sts['bucket']}.{region}.aliyuncs.com/{key}"


def _form(record: dict, pdf: PdfEntry, file_url: str) -> dict:
    return {
        "declareDocumentNo": record["declareDocumentNo"],
        "customsDeclareCode": record.get("customsDeclareCode") or "",
        "informationType": pdf.doc_type.code,
        "fileName": pdf.name,
        "fileUrl": file_url,
    }


def _has(v) -> bool:
    return v is not None and str(v).strip() != ""


def prepare_file(client: VPSClient, record: dict, pdf: PdfEntry, data: bytes,
                 res: FileResult, contract_no: str) -> None:
    """上传到 OSS，并调用 recognize 取得系统值作为提交值。"""
    res.fileUrl = oss_upload(client, pdf.name, data)
    rr = client.post(f"{API}/recognize", json=_form(record, pdf, res.fileUrl), timeout=300) or {}
    sysv = rr.get("systemValues") or {}
    rec = rr.get("recognitionValues") or {}
    values = {k: (sysv.get(k) if _has(sysv.get(k)) else rec.get(k)) for k in pdf.doc_type.fields}
    if "contractNo" in values:
        # 合同协议号以文件名为准（与平台记录只差大小写时用平台上的写法）
        values["contractNo"] = record.get("declareDocumentNo") or contract_no
    if "customsNo" in values and _has(record.get("customsDeclareCode")):
        values["customsNo"] = record["customsDeclareCode"]
    res.confirmedValues = values
    res.status = "prepared"


def confirm_file(client: VPSClient, record: dict, pdf: PdfEntry, res: FileResult) -> None:
    body = {**_form(record, pdf, res.fileUrl), "confirmedValues": res.confirmedValues}
    cr = client.post(f"{API}/confirm", json=body, timeout=120) or {}
    res.syncStatus = cr.get("syncStatus") if isinstance(cr, dict) else None
    if res.syncStatus == "FAIL":
        res.status = "saved_sync_failed"
        res.message = f"文件已保存，但WMS同步失败：{cr.get('syncErrorMessage') or ''}"
    else:
        res.status = "confirmed"
        res.message = "报关资料保存成功"


def process_group(
    client: VPSClient,
    zf: zipfile.ZipFile,
    group: Group,
    *,
    overwrite: bool = False,
    dry_run: bool = False,
    workers: int = 4,
) -> dict:
    """上传一组（一个合同协议号）的资料，返回该组结果。查不到记录等问题只影响这一组。

    status: success 全部成功 / incomplete 已传的都成功但系统中仍缺资料 / failed 失败
    """
    out = {
        "contractNo": group.contract_no,
        "customsDeclareCode": None,
        "status": "failed",
        "message": "",
        "missing": [],
        # 整组没上传（重复文件、查不到记录）时，每个文件都标记未上传
        "files": [FileResult(p.doc_type.code, p.doc_type.label, p.name, "failed", "未上传").__dict__
                  for p in group.pdfs],
    }
    if group.error:
        out["message"] = group.error
        return out
    try:
        record = find_record(client, group.contract_no)
    except Exception as e:  # noqa: BLE001
        out["message"] = "；".join(filter(None, [str(e), group.note]))
        return out
    out["customsDeclareCode"] = record.get("customsDeclareCode")

    results: list[FileResult] = []
    todo: list[tuple[PdfEntry, bytes, FileResult]] = []
    for pdf in group.pdfs:
        t = pdf.doc_type
        res = FileResult(t.code, t.label, pdf.name)
        results.append(res)
        if not overwrite and str(record.get(t.uploaded_field)) == "1":
            res.status, res.message = "skipped", "系统中已上传，未重复上传"
        elif pdf.info.file_size > MAX_PDF_SIZE:
            res.status, res.message = "failed", "文件超过 30MB，平台不接收"
        elif dry_run:
            res.status, res.message = "planned", "dry-run，未上传"
        else:
            # 先在当前线程读出内容，上传时多线程并发
            todo.append((pdf, zf.read(pdf.info), res))

    # 1) 上传 OSS + recognize：并发（recognize 单个约 1 分钟）
    def _prepare(item):
        pdf, data, res = item
        try:
            prepare_file(client, record, pdf, data, res, group.contract_no)
        except Exception as e:  # 单个文件失败不影响其他文件
            res.status, res.message = "failed", f"上传失败: {e}"

    if todo:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as ex:
            list(ex.map(_prepare, todo))

    # 2) 提交：顺序执行，避免并发更新同一条记录
    for pdf, _, res in todo:
        if res.status != "prepared":
            continue
        try:
            confirm_file(client, record, pdf, res)
        except Exception as e:  # noqa: BLE001
            res.status, res.message = "failed", f"提交失败: {e}"

    in_zip = {p.doc_type.code for p in group.pdfs}
    missing = [t.label for t in DOC_TYPES
               if t.code not in in_zip and str(record.get(t.uploaded_field)) != "1"]
    ok = {"planned", "skipped"} if dry_run else {"confirmed", "skipped"}
    bad = [r for r in results if r.status not in ok]
    uploaded = sum(r.status == "confirmed" for r in results)
    skipped = sum(r.status == "skipped" for r in results)

    out["files"] = [r.__dict__ for r in results]
    out["missing"] = missing
    if bad:
        out["status"] = "failed"
        out["message"] = "；".join(f"{r.label}：{r.message}" for r in bad)
    else:
        parts = [f"新上传 {uploaded} 个"] if uploaded else []
        if skipped:
            parts.append(f"已存在 {skipped} 个")
        if dry_run:
            parts.append("dry-run 未上传")
        if missing:
            out["status"] = "incomplete"
            parts.append(f"系统中仍缺少：{'、'.join(missing)}")
        else:
            out["status"] = "success"
        out["message"] = "，".join(parts)
    out["message"] = "；".join(filter(None, [out["message"], group.note]))
    return out
