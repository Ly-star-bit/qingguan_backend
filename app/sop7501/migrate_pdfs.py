"""把已下载的 7501 PDF 存进 MongoDB（升级到「PDF 存数据库」的版本后运行一次，可重复运行，存过的会跳过）。

在存有 PDF 的后端目录运行：
    python -m app.sop7501.migrate_pdfs
PDF 在别的目录时用 --dir 指定，例如在另一个后端目录里运行：
    python -m app.sop7501.migrate_pdfs --dir D:/rpaProject/web_vba/file/sop7501
"""
import argparse
import sys
from pathlib import Path

from app.db_mongo import db
from app.sop7501 import service


def main() -> int:
    ap = argparse.ArgumentParser(description="把已下载的 7501 PDF 存进 MongoDB")
    ap.add_argument("--dir", help=f"PDF 所在目录（默认 {service.FILE_DIR}）")
    args = ap.parse_args()
    folder = Path(args.dir) if args.dir else service.FILE_DIR
    if not folder.is_dir():
        print(f"目录不存在：{folder}")
        return 1
    total = db[service.FILES].count_documents({})
    pending = db[service.FILES].count_documents({"inMongo": {"$ne": True}})
    print(f"共 {total} 个 PDF 记录，{pending} 个还没存进 MongoDB，从 {folder} 读取……")
    res = service.sync_pdfs_to_mongo(folder)
    print(f"本次存入 {res['uploaded']} 个")
    if res["bad"]:
        print(f"{len(res['bad'])} 个文件内容与记录不符，没有存：{', '.join(res['bad'][:20])}")
    if res["missing"]:
        print(f"{res['missing']} 个在这个目录里找不到（可能在另一个后端目录，用 --dir 指定后再运行一次）：")
        for name in res["missingFiles"][:20]:
            print(f"  {name}")
    left = db[service.FILES].count_documents({"inMongo": {"$ne": True}})
    print("全部 PDF 都已在 MongoDB 里" if not left else f"还有 {left} 个没有存进 MongoDB")
    return 0 if not left else 2


if __name__ == "__main__":
    sys.exit(main())
