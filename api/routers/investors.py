"""
routers/investors.py
────────────────────
Investor logins, managed by a sub-admin (user_details.role = "subadmin") from
algo-admin's Investors page.

  GET    /algo/investors                 → the investors THIS sub-admin created (an admin: every
                                           investor, with the sub-admin each one belongs to)
  GET    /algo/investors/pnl-accounts    → every enabled crypto_pnl_accounts entry (id, name)
  GET    /algo/investors/algotest-brokers → the sub-admin's AlgoTest broker accounts (id, name)
  POST   /algo/investors                 → create {name, mobile, password, plan, pnl_account_id, algotest_broker_id}
  PUT    /algo/investors/{id}            → update {name?, password?, plan?, pnl_account_id?, algotest_broker_id?, is_active?}

  plan = "annual_return" (default; fixed yearly return — no PnL / AlgoTest account) or "profit_sharing"
  (needs a PnL account, optionally an AlgoTest account). Logins created before plans existed are profit sharing.
  DELETE /algo/investors/{id}            → remove

  PnL / Delta API accounts (crypto_pnl_accounts — what PnL Analysis reads, and what an
  investor is assigned to). Lists only ever carry the masked key; the full key/secret come
  back one account at a time, on request, for the Edit form.
  GET    /algo/investors/accounts               → all accounts (key masked, investor count)
  GET    /algo/investors/accounts/{id}/credentials → that account's api_key + api_secret
  POST   /algo/investors/accounts               → add {name, api_key, api_secret}
  PUT    /algo/investors/accounts/{id}          → update {name?, api_key?, api_secret?, enabled?}
  DELETE /algo/investors/accounts/{id}          → remove (refused while investors use it)
  POST   /algo/investors/accounts/{id}/test     → try the key against Delta right now

An investor is an ordinary user_details row (logs in with mobile + password through
/algo/auth/login) with role = "investor", created_by = the sub-admin's id and exactly
one pnl_account_id. crypto_pnl.py scopes /crypto/pnl-* to that one account, and
algotest.py shows them (read-only) only the AlgoTest broker account in algotest_broker_id,
read through the sub-admin's AlgoTest session. The frontend shows investors only PnL
Analysis and Positions.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Optional

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from fastapi import Header

from shared.auth.service import USERS_COLLECTION, decode_access_token, get_user_by_id, hash_password, normalize_mobile
import asyncio

import requests

from features.delta_exchange_client import DELTA_REST_BASE, _signed_headers
from services import algotest_risk
from shared.db.mongo import get_mongo

router = APIRouter(prefix="/algo/investors", tags=["investors"])

ACCOUNTS_COLLECTION = "crypto_pnl_accounts"
INVESTOR_PLANS = ("annual_return", "profit_sharing")


def _plan_of(doc: dict) -> str:
    return doc.get("plan") if doc.get("plan") in INVESTOR_PLANS else "profit_sharing"


def _verified_user(authorization: Optional[str] = Header(None)) -> dict:
    """Always checks the JWT signature — unlike get_current_user, which trusts an unverified
    token when AUTH_ENFORCEMENT_ENABLED is off. These endpoints hand out investor logins and
    Delta API secrets, so a forged token must never get through, whatever that flag says."""
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing authentication token")
    claims = decode_access_token(authorization.split(" ", 1)[1].strip())
    user = get_user_by_id(get_mongo(), str(claims.get("sub") or ""))
    if not user:
        raise HTTPException(status_code=401, detail="User not found")
    return user


def _require_subadmin(user: dict = Depends(_verified_user)) -> dict:
    if str(user.get("role") or "") != "subadmin" and not user.get("is_admin"):
        raise HTTPException(status_code=403, detail="Only a sub-admin can manage investors")
    if not user.get("_id"):
        raise HTTPException(status_code=401, detail="Login required")
    return user


def _account_names(db) -> dict[str, str]:
    return {str(a["_id"]): a.get("name", "") for a in db[ACCOUNTS_COLLECTION].find({}, {"name": 1})}


def _check_account(db, account_id: str) -> str:
    if not ObjectId.is_valid(account_id) or not db[ACCOUNTS_COLLECTION].find_one({"_id": ObjectId(account_id), "enabled": True}, {"_id": 1}):
        raise HTTPException(status_code=400, detail="Pick a valid PnL account")
    return account_id


def _own_investor(db, investor_id: str, user: dict) -> dict:
    """The investor, if this login may manage it: a sub-admin only their own, an admin any."""
    doc = db[USERS_COLLECTION].find_one({"_id": ObjectId(investor_id)}) if ObjectId.is_valid(investor_id) else None
    if not doc or doc.get("role") != "investor":
        raise HTTPException(status_code=404, detail="Investor not found")
    if not user.get("is_admin") and str(doc.get("created_by")) != str(user["_id"]):
        raise HTTPException(status_code=404, detail="Investor not found")
    return doc


def _owners(db, docs: list[dict]) -> dict[str, dict[str, str]]:
    """created_by id -> {name, mobile, role} of the sub-admin (or admin) who made each investor."""
    ids = {str(d.get("created_by") or "") for d in docs}
    oids = [ObjectId(i) for i in ids if ObjectId.is_valid(i)]
    out: dict[str, dict[str, str]] = {}
    for u in db[USERS_COLLECTION].find({"_id": {"$in": oids}}, {"name": 1, "mobile": 1, "role": 1, "is_admin": 1}):
        out[str(u["_id"])] = {
            "name": u.get("name", ""),
            "mobile": u.get("mobile", ""),
            "role": "admin" if u.get("is_admin") else str(u.get("role") or ""),
        }
    return out


def _view(doc: dict, names: dict[str, str], owners: Optional[dict[str, dict[str, str]]] = None) -> dict[str, Any]:
    account_id = str(doc.get("pnl_account_id") or "")
    owner_id = str(doc.get("created_by") or "")
    owner = (owners or {}).get(owner_id, {})
    return {
        "id": str(doc["_id"]),
        "name": doc.get("name", ""),
        "mobile": doc.get("mobile", ""),
        "plan": _plan_of(doc),
        "pnl_account_id": account_id,
        "pnl_account_name": names.get(account_id, ""),
        "algotest_broker_id": str(doc.get("algotest_broker_id") or ""),
        "is_active": bool(doc.get("is_active", True)),
        "created_at": doc.get("created_at"),
        "created_by_id": owner_id,
        "created_by_name": owner.get("name", ""),
        "created_by_mobile": owner.get("mobile", ""),
        "created_by_role": owner.get("role", ""),
    }


class CreateInvestor(BaseModel):
    name: str
    mobile: str
    password: str
    plan: str = "annual_return"
    pnl_account_id: str = ""
    algotest_broker_id: str = ""


class UpdateInvestor(BaseModel):
    name: Optional[str] = None
    password: Optional[str] = None
    plan: Optional[str] = None
    pnl_account_id: Optional[str] = None
    algotest_broker_id: Optional[str] = None
    is_active: Optional[bool] = None


@router.get("")
def list_investors(user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    names = _account_names(db)
    query: dict[str, Any] = {"role": "investor"}
    if not user.get("is_admin"):
        query["created_by"] = str(user["_id"])  # a sub-admin sees only their own
    docs = list(db[USERS_COLLECTION].find(query).sort("created_at", -1))
    owners = _owners(db, docs)
    return {"status": "success", "all": bool(user.get("is_admin")), "investors": [_view(d, names, owners) for d in docs]}


@router.get("/pnl-accounts")
def pnl_accounts(user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    accounts = db[ACCOUNTS_COLLECTION].find({"enabled": True}, {"name": 1}).sort([("sort_order", 1), ("name", 1)])
    return {"status": "success", "accounts": [{"id": str(a["_id"]), "name": a.get("name", "")} for a in accounts]}


@router.get("/algotest-brokers")
async def algotest_brokers(owner_id: str = "", user: dict = Depends(_require_subadmin)) -> dict:
    """Broker accounts on the sub-admin's own AlgoTest login (what the AlgoTest
    Positions page groups by) — the investor is linked to one of these. An admin
    editing another sub-admin's investor passes owner_id to list THAT sub-admin's
    accounts (the investor's Positions are read through their session)."""
    session_user = str(user["_id"])
    if owner_id and owner_id != session_user:
        if not user.get("is_admin"):
            raise HTTPException(status_code=403, detail="Only an admin can list another sub-admin's AlgoTest accounts")
        session_user = owner_id
    by_id = await algotest_risk.broker_names(session_user)
    rows = [{"id": bid, "name": (b.get("name") or b.get("alias") or bid)} for bid, b in by_id.items()]
    return {"status": "success", "brokers": sorted(rows, key=lambda r: r["name"].lower())}


@router.post("")
def create_investor(payload: CreateInvestor, user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    name = payload.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Name is required")
    if len(payload.password) < 6:
        raise HTTPException(status_code=400, detail="Password must be at least 6 characters")
    mobile = normalize_mobile(payload.mobile)
    if db[USERS_COLLECTION].find_one({"mobile": mobile}, {"_id": 1}):
        raise HTTPException(status_code=409, detail="This mobile number already has a login")
    if payload.plan not in INVESTOR_PLANS:
        raise HTTPException(status_code=400, detail="Plan must be annual return or profit sharing")
    annual = payload.plan == "annual_return"
    if not annual and not payload.pnl_account_id:
        raise HTTPException(status_code=400, detail="A profit sharing investor needs a PnL account")
    doc = {
        "mobile": mobile,
        "country_code": "+91",
        "name": name,
        "email": "",
        "password": hash_password(payload.password),
        "referral_code": None,
        "is_active": True,
        "role": "investor",
        "created_by": str(user["_id"]),
        "plan": payload.plan,
        "pnl_account_id": "" if annual else _check_account(db, payload.pnl_account_id),
        "algotest_broker_id": "" if annual else payload.algotest_broker_id.strip(),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    doc["_id"] = db[USERS_COLLECTION].insert_one(doc).inserted_id
    return {"status": "success", "investor": _view(doc, _account_names(db), _owners(db, [doc]))}


@router.put("/{investor_id}")
def update_investor(investor_id: str, payload: UpdateInvestor, user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    doc = _own_investor(db, investor_id, user)
    changes: dict[str, Any] = {}
    if payload.name is not None:
        if not payload.name.strip():
            raise HTTPException(status_code=400, detail="Name is required")
        changes["name"] = payload.name.strip()
    if payload.password:
        if len(payload.password) < 6:
            raise HTTPException(status_code=400, detail="Password must be at least 6 characters")
        changes["password"] = hash_password(payload.password)
    plan = payload.plan if payload.plan is not None else _plan_of(doc)
    if plan not in INVESTOR_PLANS:
        raise HTTPException(status_code=400, detail="Plan must be annual return or profit sharing")
    if payload.plan is not None:
        changes["plan"] = plan
    if plan == "annual_return":
        # an annual return investor has no PnL / AlgoTest account
        changes["pnl_account_id"] = ""
        changes["algotest_broker_id"] = ""
    else:
        pnl = payload.pnl_account_id if payload.pnl_account_id is not None else str(doc.get("pnl_account_id") or "")
        if not pnl:
            raise HTTPException(status_code=400, detail="A profit sharing investor needs a PnL account")
        changes["pnl_account_id"] = _check_account(db, pnl)
        if payload.algotest_broker_id is not None:
            changes["algotest_broker_id"] = payload.algotest_broker_id.strip()
    if payload.is_active is not None:
        changes["is_active"] = payload.is_active
    if changes:
        changes["updated_at"] = datetime.now(timezone.utc).isoformat()
        db[USERS_COLLECTION].update_one({"_id": doc["_id"]}, {"$set": changes})
        doc.update(changes)
    return {"status": "success", "investor": _view(doc, _account_names(db), _owners(db, [doc]))}


@router.delete("/{investor_id}")
def delete_investor(investor_id: str, user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    doc = _own_investor(db, investor_id, user)
    db[USERS_COLLECTION].delete_one({"_id": doc["_id"]})
    return {"status": "success"}


# ── PnL / Delta API accounts ──────────────────────────────────────────────────

def _mask(key: str) -> str:
    key = key or ""
    return f"{key[:4]}…{key[-6:]}" if len(key) > 12 else ("•" * len(key))


def _account_view(doc: dict, investor_counts: dict[str, int]) -> dict[str, Any]:
    aid = str(doc["_id"])
    return {
        "id": aid,
        "name": doc.get("name", ""),
        "api_key_masked": _mask(doc.get("api_key", "")),
        "has_secret": bool(doc.get("api_secret")),
        "enabled": bool(doc.get("enabled", True)),
        "sort_order": doc.get("sort_order"),
        "investors": investor_counts.get(aid, 0),
        "created_at": doc.get("created_at"),
        "updated_at": doc.get("updated_at"),
    }


def _investor_counts(db) -> dict[str, int]:
    counts: dict[str, int] = {}
    for u in db[USERS_COLLECTION].find({"role": "investor", "pnl_account_id": {"$nin": [None, ""]}}, {"pnl_account_id": 1}):
        key = str(u["pnl_account_id"])
        counts[key] = counts.get(key, 0) + 1
    return counts


def _account_or_404(db, account_id: str) -> dict:
    doc = db[ACCOUNTS_COLLECTION].find_one({"_id": ObjectId(account_id)}) if ObjectId.is_valid(account_id) else None
    if not doc:
        raise HTTPException(status_code=404, detail="Account not found")
    return doc


class CreateAccount(BaseModel):
    name: str
    api_key: str
    api_secret: str


class UpdateAccount(BaseModel):
    name: Optional[str] = None
    api_key: Optional[str] = None
    api_secret: Optional[str] = None
    enabled: Optional[bool] = None


@router.get("/accounts")
def list_accounts(user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    counts = _investor_counts(db)
    docs = db[ACCOUNTS_COLLECTION].find({}).sort([("sort_order", 1), ("name", 1)])
    return {"status": "success", "accounts": [_account_view(d, counts) for d in docs]}


@router.post("/accounts")
def create_account(payload: CreateAccount, user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    name, key, secret = payload.name.strip(), payload.api_key.strip(), payload.api_secret.strip()
    if not name or not key or not secret:
        raise HTTPException(status_code=400, detail="Name, API key and API secret are all required")
    coll = db[ACCOUNTS_COLLECTION]
    if coll.find_one({"name": {"$regex": f"^{re.escape(name)}$", "$options": "i"}}, {"_id": 1}):
        raise HTTPException(status_code=409, detail="An account with this name already exists")
    if coll.find_one({"api_key": key}, {"_id": 1}):
        raise HTTPException(status_code=409, detail="This API key is already added")
    last = coll.find_one({}, {"sort_order": 1}, sort=[("sort_order", -1)])
    now = datetime.now(timezone.utc).isoformat()
    doc = {"name": name, "api_key": key, "api_secret": secret, "enabled": True,
           "sort_order": int((last or {}).get("sort_order") or 0) + 1,
           "created_by": str(user["_id"]), "created_at": now, "updated_at": now}
    doc["_id"] = coll.insert_one(doc).inserted_id
    return {"status": "success", "account": _account_view(doc, {})}


@router.get("/accounts/{account_id}/credentials")
def account_credentials(account_id: str, user: dict = Depends(_require_subadmin)) -> dict:
    """Full key + secret of one account, for the sub-admin's Edit form only."""
    doc = _account_or_404(get_mongo().raw, account_id)
    return {"status": "success", "api_key": doc.get("api_key", ""), "api_secret": doc.get("api_secret", "")}


@router.put("/accounts/{account_id}")
def update_account(account_id: str, payload: UpdateAccount, user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    doc = _account_or_404(db, account_id)
    coll = db[ACCOUNTS_COLLECTION]
    changes: dict[str, Any] = {}
    if payload.name is not None:
        name = payload.name.strip()
        if not name:
            raise HTTPException(status_code=400, detail="Name is required")
        if coll.find_one({"_id": {"$ne": doc["_id"]}, "name": {"$regex": f"^{re.escape(name)}$", "$options": "i"}}, {"_id": 1}):
            raise HTTPException(status_code=409, detail="An account with this name already exists")
        changes["name"] = name
    if payload.api_key:
        if coll.find_one({"_id": {"$ne": doc["_id"]}, "api_key": payload.api_key.strip()}, {"_id": 1}):
            raise HTTPException(status_code=409, detail="This API key is already added")
        changes["api_key"] = payload.api_key.strip()
    if payload.api_secret:
        changes["api_secret"] = payload.api_secret.strip()
    if payload.enabled is not None:
        changes["enabled"] = payload.enabled
    if changes:
        changes["updated_at"] = datetime.now(timezone.utc).isoformat()
        coll.update_one({"_id": doc["_id"]}, {"$set": changes})
        doc.update(changes)
    return {"status": "success", "account": _account_view(doc, _investor_counts(db))}


@router.delete("/accounts/{account_id}")
def delete_account(account_id: str, user: dict = Depends(_require_subadmin)) -> dict:
    db = get_mongo().raw
    doc = _account_or_404(db, account_id)
    used = _investor_counts(db).get(account_id, 0)
    if used:
        raise HTTPException(status_code=409, detail=f"{used} investor(s) still use this account — move them to another account first")
    db[ACCOUNTS_COLLECTION].delete_one({"_id": doc["_id"]})
    return {"status": "success"}


@router.post("/accounts/{account_id}/test")
async def test_account(account_id: str, user: dict = Depends(_require_subadmin)) -> dict:
    """One signed read-only Delta call (wallet balances) with this account's key — tells
    you straight away whether the key/secret work and this server's IP is whitelisted."""
    doc = _account_or_404(get_mongo().raw, account_id)
    path = "/v2/wallet/balances"

    def call() -> dict:
        headers = _signed_headers("GET", path, "", "", doc.get("api_key", ""), doc.get("api_secret", ""))
        return requests.get(f"{DELTA_REST_BASE}{path}", headers=headers, timeout=10).json()

    try:
        data = await asyncio.to_thread(call)
    except Exception as exc:
        return {"ok": False, "message": f"Couldn't reach Delta: {exc}"}
    if data.get("success"):
        usd = next((b for b in data.get("result") or [] if b.get("asset_symbol") == "USD"), None)
        balance = float((usd or {}).get("balance") or 0)
        return {"ok": True, "message": f"Key works — USD wallet balance {balance:,.2f}"}
    error = data.get("error") or {}
    code = error.get("code") if isinstance(error, dict) else str(error)
    context = error.get("context") if isinstance(error, dict) else None
    hint = ""
    if code == "ip_not_whitelisted_for_api_key":
        ip = (context or {}).get("client_ip") if isinstance(context, dict) else None
        hint = f" — add {ip or 'this server’s public IP'} to the key's IP whitelist on Delta"
    return {"ok": False, "message": f"Delta refused the key: {code}{hint}"}
