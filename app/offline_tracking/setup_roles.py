"""开通「单号轨迹查询」页面：登记接口、创建菜单、权限项和一个系统角色。

  offline_tracking_viewer    查看单号和官网截图（3 个 GET 接口，页面没有写操作）
之后给员工开通只需在「用户」→ 权限与角色配置 →「角色继承」里加上这个角色，菜单和接口权限一次生效。
admin 及拥有 admin_role 的账号不需要分配。

用法（在 qingguan_backend 目录下，使用与后端相同的 .env）：
    python -m app.offline_tracking.setup_roles --dry-run
    python -m app.offline_tracking.setup_roles
可重复执行，已存在的接口、菜单、角色、规则不会重复创建。执行后重启后端（或调用 /api/casbin/policies/reload）。
"""
import argparse
import sys
from datetime import datetime

from bson import ObjectId
from bson.errors import InvalidId

from app.db_mongo import db, enforcer
from app.permission_core import dump_attrs, norm_path, normalize_obj, sanitize_description
from app.offline_tracking.apis.offline_tracking import offline_tracking_router

MENU_PATH = "/business/offline_tracking"
MENU_NAME = "单号轨迹查询"
OLD_NAME = "未上线单号"  # 改名前开通过的环境，重跑本脚本时一并改名
# 新菜单放在与「HUBS 查验工作台」相同的父菜单下；找不到时作为顶级菜单
SIBLING_MENU_PATH = "/business/inspection"


def _routes():
    """从路由读取接口（路径不带 /api，与「从 OpenAPI 同步」一致）。"""
    out = []
    for r in offline_tracking_router.routes:
        for m in sorted(r.methods or []):
            if m in ("GET", "POST"):
                out.append((m, r.path, r.summary or r.path))
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description="开通单号轨迹查询页面的接口、菜单和角色")
    parser.add_argument("--dry-run", action="store_true", help="只显示将要做的修改，不写入")
    args = parser.parse_args()
    write = not args.dry_run

    routes = _routes()
    read = [(m, p) for m, p, _ in routes if m == "GET"]
    role_specs = {
        "offline_tracking_viewer": ("单号轨迹查询：查看", read),
    }

    # 1. 接口登记（与「接口管理 → 从 OpenAPI 同步」写入的格式相同）
    endpoints = {}
    for e in db.api_endpoints.find():
        endpoints.setdefault((str(e.get("Method") or "").upper(), norm_path(e.get("Path"))), e)
    group = offline_tracking_router.tags[-1]
    for method, path, summary in routes:
        if (method, norm_path(path)) in endpoints:
            continue
        print(f"登记接口：{method} {path}（{summary}）")
        doc = {
            "ApiGroup": group,
            "Method": method,
            "Type": "ACL",
            "Path": path,
            "Description": summary,
            "PermissionCode": f"{group.lower()}_{summary}:{'read' if method == 'GET' else 'create'}",
        }
        if write:
            doc["_id"] = db.api_endpoints.insert_one(doc).inserted_id
        else:
            doc["_id"] = "(dry-run)"
        endpoints[(method, norm_path(path))] = doc

    # 2. 菜单
    menu = db.menu.find_one({"path": MENU_PATH})
    if not menu:
        sibling = db.menu.find_one({"path": SIBLING_MENU_PATH})
        parent_id = (sibling or {}).get("parent_id") or None
        try:
            parent = db.menu.find_one({"_id": ObjectId(parent_id)}) if parent_id else None
        except (InvalidId, TypeError):
            parent = None
        print(f"创建菜单：{MENU_NAME}（{MENU_PATH}），父菜单：{(parent or {}).get('name') or '无（顶级）'}")
        menu = {"name": MENU_NAME, "path": MENU_PATH, "parent_id": parent_id}
        if write:
            menu["_id"] = db.menu.insert_one(dict(menu)).inserted_id
    elif menu.get("name") == OLD_NAME:
        print(f"菜单改名：{OLD_NAME} → {MENU_NAME}")
        if write:
            db.menu.update_one({"_id": menu["_id"]}, {"$set": {"name": MENU_NAME}})
    menu_id = str(menu.get("_id")) if menu.get("_id") else None

    # 3. 每个接口对应的权限项（没有就创建，并挂到菜单下）
    items = {}
    for method, path, _ in routes:
        e = endpoints[(method, norm_path(path))]
        if e["_id"] == "(dry-run)":
            items[(method, path)] = "(dry-run)"
            continue
        perms = list(db.permissions.find({"code": str(e["_id"])}))
        item = next((p for p in perms if not p.get("dynamic_params")), None)
        if item:
            items[(method, path)] = str(item["_id"])
            if menu_id and menu_id not in (item.get("menu_ids") or []) and write:
                db.permissions.update_one({"_id": item["_id"]}, {"$addToSet": {"menu_ids": menu_id}})
            continue
        print(f"创建权限项：{e.get('Description')}（{method} {path}）")
        doc = {
            "code": str(e["_id"]),
            "name": e.get("Description") or f"{method} {path}",
            "action": {"GET": "read", "POST": "create"}[method],
            "description": e.get("Description") or "",
            "menu_ids": [menu_id] if menu_id else [],
        }
        items[(method, path)] = str(db.permissions.insert_one(doc).inserted_id) if write else "(dry-run)"

    # 4. 角色及其接口规则
    for role_name, (description, keys) in role_specs.items():
        if db.users.find_one({"username": role_name}, {"_id": 1}):
            sys.exit(f"角色名 {role_name} 与已有用户重名，已停止")
        role = db.roles.find_one({"role_name": role_name})
        wanted = [items[k] for k in keys]
        if not role:
            print(f"创建角色：{role_name}（{description}）")
            if write:
                now = datetime.now()
                db.roles.insert_one({
                    "role_name": role_name, "description": description, "permissions": wanted,
                    "status": 1, "created_at": now, "updated_at": now,
                })
        else:
            if str(role.get("description") or "").startswith(OLD_NAME):
                print(f"角色说明改为：{description}")
                if write:
                    db.roles.update_one({"_id": role["_id"]}, {"$set": {"description": description}})
            add = [i for i in wanted if i not in (role.get("permissions") or [])]
            if add:
                print(f"角色 {role_name} 补充权限项 {len(add)} 个")
                if write:
                    db.roles.update_one(
                        {"_id": role["_id"]},
                        {"$push": {"permissions": {"$each": add}}, "$set": {"updated_at": datetime.now()}},
                    )
        for method, path in keys:
            obj = normalize_obj(path)
            if enforcer.get_filtered_named_policy("p", 0, role_name, obj, method):
                continue
            print(f"  规则：{role_name} {method} {obj}")
            if write:
                desc = sanitize_description(endpoints[(method, norm_path(path))].get("Description") or f"{role_name} - {path}")
                enforcer.add_named_policy("p", [role_name, obj, method, dump_attrs({}), "allow", desc])

    if args.dry_run:
        print("dry-run：未写入任何数据")
    else:
        print("完成。请重启后端（或调用 /api/casbin/policies/reload），然后在「用户」里给员工分配 offline_tracking_viewer。")


if __name__ == "__main__":
    main()
