"""
时颖物流供应商平台 (https://vps.qu-yuanfang.com) 登录客户端 —— 纯 HTTP，无浏览器。
由独立脚本 shiying_upload/vps_login.py 移植而来。

逆向结论（来自 js/page-login.*.js + js/app.*.js）：
  1. POST https://api-erp.qu-yuanfang.com/oauth2/password-grant-type/get-token
       body(JSON): {clientId, userName, password(明文), systemCode, grantType:"password"}
       resp: {successful, sessionToken, userId, userName, name, role, dutyName, message, ...}
  2. 之后所有接口带请求头:
       authorization: Bearer <sessionToken>
       location:      <仓库位置>   (默认 QUANZHOU，登录后由 company/info 返回)
  3. GET  https://api-erp-gateway.qu-yuanfang.com/vps/vps-channel-freight/company/info -> {location, ...}
  4. POST https://api-erp-gateway.qu-yuanfang.com/vps/verify-login {userName, password}
       type 0 = 正常; 2 = 有提示但可继续; 1 = 必须先修改密码
  密码无加密、无签名、无验证码；token 过期后接口返回 401。

账号密码在后端 .env 中配置 SHIYING_VPS_USERNAME / SHIYING_VPS_PASSWORD；
登录令牌缓存在 file/shiying/vps_session.json（目录可用 SHIYING_FILE_DIR 修改），重启后不必重新登录。
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import requests
from loguru import logger

DOMAIN = "qu-yuanfang.com"
SSO_BASE = f"https://api-erp.{DOMAIN}"           # /oauth2/* 等 (前端 request.c)
GATEWAY_BASE = f"https://api-erp-gateway.{DOMAIN}"  # /vps/* 业务接口 (前端 request.a)
WEB_ORIGIN = f"https://vps.{DOMAIN}"

CLIENT_ID = "vps-platform"
SYSTEM_CODE = "vps-platform"
DEFAULT_LOCATION = "QUANZHOU"

FILE_DIR = Path(os.getenv("SHIYING_FILE_DIR", "./file/shiying"))
DEFAULT_CACHE = FILE_DIR / "vps_session.json"

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36"
)


class VPSLoginError(RuntimeError):
    pass


class VPSAPIError(requests.HTTPError):
    """接口返回非 2xx，message 为服务端返回的 message / fieldErrors。"""


class VPSClient:
    def __init__(
        self,
        username: str,
        password: str,
        cache_file: Path | str | None = DEFAULT_CACHE,
        timeout: float = 30,
    ):
        self.username = username
        self.password = password
        self.cache_file = Path(cache_file) if cache_file else None
        self.timeout = timeout

        self.token: str | None = None
        self.location: str = DEFAULT_LOCATION
        self.user_info: dict = {}

        self.s = requests.Session()
        self.s.headers.update(
            {
                "User-Agent": UA,
                "Accept": "application/json, text/plain, */*",
                "Content-Type": "application/json",
                "Origin": WEB_ORIGIN,
                "Referer": WEB_ORIGIN + "/",
                "X-Skip-Catch-Excetpion": "no-skip",  # 前端原样拼写
            }
        )

    # ------------------------------------------------------------------ headers
    def _auth_headers(self) -> dict:
        # 前端: authorization: "Bearer " + localStorage.authorization (未登录时为 "Bearer null")
        return {
            "authorization": f"Bearer {self.token}" if self.token else "Bearer null",
            "location": self.location or DEFAULT_LOCATION,
        }

    # ------------------------------------------------------------------ login
    def login(self) -> dict:
        """完整登录流程，等价于点击页面上的“登录”按钮。"""
        payload = {
            "clientId": CLIENT_ID,
            "userName": self.username,
            "password": self.password,
            "systemCode": SYSTEM_CODE,
            "grantType": "password",
        }
        self.token = None
        r = self.s.post(
            f"{SSO_BASE}/oauth2/password-grant-type/get-token",
            json=payload,
            headers=self._auth_headers(),
            timeout=self.timeout,
        )
        r.raise_for_status()
        data = r.json()
        if not data.get("successful") or not data.get("sessionToken"):
            raise VPSLoginError(data.get("message") or "登录失败")

        self.token = data["sessionToken"]
        self.user_info = {
            k: data.get(k) for k in ("userId", "userName", "name", "role", "dutyName")
        }

        # 前端紧接着取公司信息，拿到 location 作为后续请求头
        try:
            info = self.get("/vps/vps-channel-freight/company/info", _retry=False)
            if isinstance(info, dict) and info.get("location"):
                self.location = info["location"]
        except requests.HTTPError:
            pass

        # 前端再调用 verify-login 判断是否需要改密码
        v = self.post(
            "/vps/verify-login",
            json={"userName": self.username, "password": self.password},
            _retry=False,
        )
        vtype = v.get("type") if isinstance(v, dict) else None
        if vtype == 1:
            raise VPSLoginError(f"账号需要先修改密码: {v.get('message')}")
        if vtype == 2 and v.get("message"):
            logger.warning(f"时颖平台登录提示: {v['message']}")

        self._save_cache()
        return self.user_info

    def ensure_login(self, force: bool = False) -> dict:
        """有可用缓存 token 就复用，否则重新登录。"""
        if not force and (self.token or self._load_cache()) and self.is_logged_in():
            return self.user_info
        return self.login()

    def is_logged_in(self) -> bool:
        if not self.token:
            return False
        r = self.s.get(
            f"{GATEWAY_BASE}/vps/vps-channel-freight/company/info",
            headers=self._auth_headers(),
            timeout=self.timeout,
        )
        return r.status_code == 200

    # ------------------------------------------------------------------ requests
    def request(self, method: str, path: str, *, base: str = GATEWAY_BASE,
                _retry: bool = True, **kw):
        """带 token 的请求；遇到 401 自动重新登录并重试一次。返回 JSON（或文本）。"""
        url = path if path.startswith("http") else base + path
        headers = {**self._auth_headers(), **kw.pop("headers", {})}
        timeout = kw.pop("timeout", self.timeout)
        r = self.s.request(method, url, headers=headers, timeout=timeout, **kw)
        if r.status_code == 401 and _retry:
            self.login()
            headers.update(self._auth_headers())
            r = self.s.request(method, url, headers=headers, timeout=timeout, **kw)
        if r.status_code >= 400:
            msg = r.text[:500]
            try:
                body = r.json()
                fe = body.get("fieldErrors")
                msg = "".join(f"[{e.get('message')}]" for e in fe) if fe else body.get("message") or msg
            except ValueError:
                pass
            raise VPSAPIError(f"{r.status_code} {method} {path}: {msg}", response=r)
        if not r.content:
            return r.status_code
        try:
            return r.json()
        except ValueError:
            return r.text

    def get(self, path: str, **kw):
        return self.request("GET", path, **kw)

    def post(self, path: str, **kw):
        return self.request("POST", path, **kw)

    # ------------------------------------------------------------------ cache
    def _save_cache(self):
        if not self.cache_file:
            return
        try:
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            self.cache_file.write_text(
                json.dumps(
                    {
                        "username": self.username,
                        "token": self.token,
                        "location": self.location,
                        "user_info": self.user_info,
                        "saved_at": int(time.time()),
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )
            os.chmod(self.cache_file, 0o600)
        except OSError as e:
            logger.warning(f"时颖平台登录令牌缓存写入失败: {e}")

    def _load_cache(self) -> bool:
        if not self.cache_file or not self.cache_file.exists():
            return False
        try:
            c = json.loads(self.cache_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return False
        if c.get("username") != self.username or not c.get("token"):
            return False
        self.token = c["token"]
        self.location = c.get("location") or DEFAULT_LOCATION
        self.user_info = c.get("user_info") or {}
        return True


def client_from_env(**kw) -> VPSClient:
    u, p = os.getenv("SHIYING_VPS_USERNAME"), os.getenv("SHIYING_VPS_PASSWORD")
    if not u or not p:
        raise VPSLoginError("后端 .env 中未配置时颖平台账号 SHIYING_VPS_USERNAME / SHIYING_VPS_PASSWORD")
    return VPSClient(u, p, **kw)
