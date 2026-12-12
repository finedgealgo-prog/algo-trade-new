"""
services/algotest_client.py
───────────────────────────
Logs into algotest.in from our backend and calls its REST API with the
resulting session — replaces copying cookie/CSRF out of DevTools by hand.

Contract (from AlgoTest's own frontend bundle, algotest/test.js):
  - POST https://api.algotest.in/login  {phoneNumber, password}
      -> Set-Cookie: access_token_cookie (Flask-JWT-Extended JWT, ~72h),
                     csrf_access_token
  - every call: cookies + header X-CSRF-TOKEN-ACCESS: <csrf_access_token>
  - GET  /execution/v2/executions?environment=live|paper   (live / forward test)
  - PUT  /execution/v2/square-off/{execution_id}           (square off one strategy)

Session (cookies, csrf, JWT exp, and the login credentials so an expired
session can re-login unattended) is stored per user in Mongo
`algotest_session`, _id = our user_id.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
import jwt

from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

BACKEND_URL = "https://api.algotest.in"
COLLECTION = "algotest_session"
ENVIRONMENTS = ("live", "paper")

_BROWSER_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "origin": "https://algotest.in",
    "referer": "https://algotest.in/",
    "user-agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
    ),
}

# Re-login this long before the JWT's own exp, so a long-running loop
# never fires a request with a token that expires mid-flight.
_EXP_MARGIN_SECONDS = 15 * 60

# One login at a time per user (loop + UI request racing on a 401).
_login_locks: dict[str, asyncio.Lock] = {}


class AlgoTestError(Exception):
    def __init__(self, message: str, status_code: int = 502) -> None:
        super().__init__(message)
        self.status_code = status_code


def _coll():
    return get_mongo().raw[COLLECTION]


def _jwt_exp(access_token: str) -> Optional[int]:
    try:
        claims = jwt.decode(access_token, options={"verify_signature": False})
        return int(claims.get("exp")) if claims.get("exp") else None
    except Exception:
        return None


def _parse_cookie_string(raw: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for part in (raw or "").split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            if k.strip():
                out[k.strip()] = v.strip()
    return out


def _normalize_phone(phone: str) -> str:
    """AlgoTest's /login schema requires '^\\+91\\d{10}$' — a bare 10-digit
    number gets 400 "Bad Object"."""
    digits = "".join(ch for ch in str(phone or "") if ch.isdigit())
    if len(digits) == 10:
        return "+91" + digits
    if len(digits) == 12 and digits.startswith("91"):
        return "+" + digits
    return str(phone or "").strip()


def _mask_phone(phone: str) -> str:
    phone = str(phone or "")
    return phone[:2] + "*" * max(0, len(phone) - 4) + phone[-2:] if len(phone) > 4 else phone


def get_session(user_id: str) -> Optional[dict]:
    return _coll().find_one({"_id": user_id})


def session_status(user_id: str) -> dict:
    doc = get_session(user_id) or {}
    exp = doc.get("exp")
    now = int(time.time())
    return {
        "logged_in": bool(doc.get("cookies")) and (not exp or exp > now),
        "has_credentials": bool(doc.get("phone") and doc.get("password")),
        "phone": _mask_phone(doc.get("phone", "")),
        "exp": exp,
        "expires_in_seconds": (exp - now) if exp else None,
        "last_login_at": doc.get("last_login_at"),
        "last_error": doc.get("last_error", ""),
        "source": doc.get("source", ""),
    }


def _save_session(user_id: str, cookies: dict[str, str], source: str, extra: Optional[dict] = None) -> dict:
    access = cookies.get("access_token_cookie", "")
    csrf = cookies.get("csrf_access_token", "")
    if not access or not csrf:
        raise AlgoTestError("AlgoTest login response had no access_token_cookie / csrf_access_token", 502)
    update = {
        "cookies": cookies,
        "csrf": csrf,
        "exp": _jwt_exp(access),
        "source": source,
        "last_login_at": datetime.now(timezone.utc).isoformat(),
        "last_error": "",
    }
    update.update(extra or {})
    _coll().update_one({"_id": user_id}, {"$set": update}, upsert=True)
    return update


async def login(user_id: str, phone: Optional[str] = None, password: Optional[str] = None, save_credentials: bool = True) -> dict:
    """Phone/password login. With no phone/password given, re-uses the
    stored ones (unattended re-login)."""
    lock = _login_locks.setdefault(user_id, asyncio.Lock())
    async with lock:
        doc = get_session(user_id) or {}
        phone = _normalize_phone(phone or doc.get("phone") or "")
        password = password or doc.get("password") or ""
        if not phone or not password:
            raise AlgoTestError("AlgoTest phone/password not set — login once from the AlgoTest Positions page", 400)

        async with httpx.AsyncClient(timeout=30.0, headers=_BROWSER_HEADERS) as client:
            try:
                resp = await client.post(f"{BACKEND_URL}/login", json={"phoneNumber": phone, "password": password})
            except httpx.HTTPError as exc:
                raise AlgoTestError(f"AlgoTest login request failed: {exc}", 502) from exc

        if resp.status_code >= 400:
            try:
                msg = resp.json().get("msg") or resp.text
            except Exception:
                msg = resp.text
            _coll().update_one({"_id": user_id}, {"$set": {"last_error": f"login {resp.status_code}: {msg}"[:500]}}, upsert=True)
            # 400 (not 401): this is AlgoTest rejecting the AlgoTest
            # credentials, not our own app session.
            raise AlgoTestError(
                f"AlgoTest login rejected ({resp.status_code}: {msg}) — use your algotest.in phone/password, "
                f"not this app's login. Google-login AlgoTest account? Use the cookie paste option."[:400],
                400 if resp.status_code in (400, 401, 403, 422) else 502,
            )

        cookies = {k: v for k, v in resp.cookies.items()}
        extra = {"phone": phone, "password": password} if save_credentials else {}
        saved = _save_session(user_id, cookies, "login", extra)
        log.info("[algotest] login ok user=%s exp=%s", user_id, saved.get("exp"))
        return session_status(user_id)


def save_manual_session(user_id: str, cookie_header: str, csrf: str = "") -> dict:
    """Fallback when /login is blocked (captcha/OTP): paste the Cookie header
    (and optionally the x-csrf-token-access value) from a browser request."""
    cookies = _parse_cookie_string(cookie_header)
    keep = {k: v for k, v in cookies.items() if k in ("access_token_cookie", "csrf_access_token", "refresh_token_cookie", "csrf_refresh_token")}
    if csrf and "csrf_access_token" not in keep:
        keep["csrf_access_token"] = csrf.strip()
    _save_session(user_id, keep, "manual")
    return session_status(user_id)


def logout(user_id: str, forget_credentials: bool = False) -> dict:
    unset = {"cookies": "", "csrf": "", "exp": ""}
    if forget_credentials:
        unset.update({"phone": "", "password": ""})
    _coll().update_one({"_id": user_id}, {"$unset": unset})
    return session_status(user_id)


async def _ensure_session(user_id: str) -> dict:
    doc = get_session(user_id) or {}
    exp = doc.get("exp")
    expired = not doc.get("cookies") or (exp and exp - _EXP_MARGIN_SECONDS <= time.time())
    if expired:
        if doc.get("phone") and doc.get("password"):
            await login(user_id)
            doc = get_session(user_id) or {}
        elif not doc.get("cookies"):
            raise AlgoTestError("Not logged into AlgoTest", 401)
    return doc


async def request(user_id: str, method: str, path: str, *, params: Optional[dict] = None, json_body: Any = None, timeout: float = 20.0, _retry: bool = True) -> Any:
    doc = await _ensure_session(user_id)
    cookies: dict[str, str] = doc.get("cookies") or {}
    headers = dict(_BROWSER_HEADERS)
    headers["x-csrf-token-access"] = doc.get("csrf") or cookies.get("csrf_access_token", "")
    headers["cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())
    url = f"{BACKEND_URL}/{path.lstrip('/')}"
    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            resp = await client.request(method, url, params=params, json=json_body, headers=headers)
        except httpx.HTTPError as exc:
            raise AlgoTestError(f"AlgoTest {method} {path} failed: {exc}", 502) from exc

    # 401 = expired/invalid JWT, 422 = Flask-JWT-Extended's "bad/missing
    # CSRF or token" — both mean "session gone": re-login once and retry.
    if resp.status_code in (401, 422) and _retry and doc.get("phone") and doc.get("password"):
        log.info("[algotest] %s %s -> %s, re-login", method, path, resp.status_code)
        await login(user_id)
        return await request(user_id, method, path, params=params, json_body=json_body, timeout=timeout, _retry=False)

    if resp.status_code >= 400:
        try:
            msg = resp.json().get("msg") or resp.text
        except Exception:
            msg = resp.text
        raise AlgoTestError(f"AlgoTest {method} {path} -> {resp.status_code}: {msg}"[:300], 401 if resp.status_code in (401, 422) else 502)
    try:
        return resp.json()
    except ValueError:
        return {"raw": resp.text}


def _extract_executions(payload: Any) -> list[dict]:
    """Response is a list of executions; tolerate a wrapper dict too."""
    if isinstance(payload, list):
        return [x for x in payload if isinstance(x, dict)]
    if isinstance(payload, dict):
        for key in ("executions", "data", "Data", "strategies"):
            if isinstance(payload.get(key), list):
                return [x for x in payload[key] if isinstance(x, dict)]
        for value in payload.values():
            if isinstance(value, list) and value and isinstance(value[0], dict) and "legs" in value[0]:
                return value
    return []


async def fetch_executions(user_id: str, environment: str) -> list[dict]:
    if environment not in ENVIRONMENTS:
        raise AlgoTestError(f"environment must be one of {ENVIRONMENTS}", 400)
    payload = await request(user_id, "GET", "/execution/v2/executions", params={"environment": environment})
    return _extract_executions(payload)


async def square_off(user_id: str, execution_id: str) -> dict:
    payload = await request(user_id, "PUT", f"/execution/v2/square-off/{execution_id}")
    return payload if isinstance(payload, dict) else {"result": payload}


async def fetch_brokers(user_id: str) -> list[dict]:
    """The user's AlgoTest broker accounts — id/alias/type only (the raw
    rows carry app_keys etc., never passed on)."""
    payload = await request(user_id, "GET", "/brokers")
    rows = payload.get("brokers") if isinstance(payload, dict) else payload
    out = []
    for b in rows or []:
        if not isinstance(b, dict) or b.get("deleted"):
            continue
        out.append({
            "id": str(b.get("_id") or ""),
            "name": b.get("alias") or str(b.get("broker") or "").replace("Broker.", ""),
            "broker_type": str(b.get("broker") or "").replace("Broker.", ""),
            "logged_until": b.get("logged_until"),
        })
    return out
