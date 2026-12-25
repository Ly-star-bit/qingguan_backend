"""从本地文件夹找官网截图。图片不进数据库，官网状态等信息由截图脚本写在 MongoDB 里。

文件夹由环境变量 OFFLINE_TRACKING_SHOT_DIR 指定，默认 ./file/tracking_shots。子目录怎么分都行，认的是文件名：
  <子单号>.png 或 <子单号>__<任意内容>.png          结果页截图（也支持 .jpg）
  _failed/<子单号>_attempt<N>.png                  抓取失败时的现场
其他以 _ 或 . 开头的目录和文件不读。同一单号有多张时取最新的。
"""
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict

_IMAGE_SUFFIXES = (".png", ".jpg", ".jpeg")
_FAILED_RE = re.compile(r"^(.+)_attempt\d+$")
_FAILED_DIR = "_failed"


def shot_dir() -> Path:
    return Path(os.getenv("OFFLINE_TRACKING_SHOT_DIR") or "file/tracking_shots").resolve()


@dataclass
class Shots:
    images: Dict[str, Path] = field(default_factory=dict)
    failed: Dict[str, Path] = field(default_factory=dict)


def _mtime(path: Path) -> float:
    try:
        return path.stat().st_mtime
    except OSError:
        return 0.0


def _keep_newest(bucket: Dict[str, Path], tn: str, path: Path) -> None:
    if tn not in bucket or _mtime(path) > _mtime(bucket[tn]):
        bucket[tn] = path


def scan() -> Shots:
    shots = Shots()
    for dirpath, dirnames, filenames in os.walk(shot_dir()):
        dirnames[:] = [d for d in dirnames if d == _FAILED_DIR or not d.startswith(("_", "."))]
        folder = Path(dirpath)
        for name in filenames:
            path = folder / name
            if name.startswith(".") or path.suffix.lower() not in _IMAGE_SUFFIXES:
                continue
            if folder.name == _FAILED_DIR:
                m = _FAILED_RE.match(path.stem)
                if m:
                    _keep_newest(shots.failed, m.group(1), path)
            else:
                _keep_newest(shots.images, path.stem.split("__")[0].strip(), path)
    return shots
