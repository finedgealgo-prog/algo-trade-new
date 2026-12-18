"""
routers/admin_users.py
──────────────────────
Admin → User List / edit one user. ADMIN ONLY (checked on every call, whatever AUTH_ENFORCEMENT_ENABLED says).

  GET  /algo/admin/user-accounts                    → page of users (+ how each one signs in), ?q= name / mobile / email
  GET  /algo/admin/user-accounts/check-mobile       → ?mobile=&exclude_id= : is this mobile already used by someone else?
  GET  /algo/admin/user-accounts/{id}               → one user's details
  PUT  /algo/admin/user-accounts/{id}               → change name / mobile / email / active
  DELETE /algo/admin/user-accounts/{id}             → delete the account (not an admin, not yourself)

Rules: a mobile or email already used by another user is refused (409); admin accounts can only be changed by
themselves; an admin cannot deactivate their own account; a Google-linked user's email is fixed (it is the
verified Google email). Every change is written to `user_audit_log`.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Optional

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from api.routers.investors import _verified_user
from shared.auth import ratelimit
from shared.auth.service import USERS_COLLECTION, normalize_email, normalize_mobile
from shared.db.mongo import get_mongo

router = APIRouter(prefix="/algo/admin/user-accounts", tags=["admin-users"])
AUDIT_COLLECTION = "user_audit_log"


def _admin(user: dict = Depends(_verified_user)) -> dict:
    if not user.get("is_admin"):
        raise HTTPException(status_code=403, detail="Only an admin can manage users")
    return user


def _methods(d: dict) -> list[str]:
    """How this account can sign in: "google" and/or "password" (mobile + password)."""
    out = []
    if d.get("google_sub"):
        out.append("google")
    if d.get("auth_provider") != "google":   # Google-created accounts have a random password nobody knows
        out.append("password")
    return out


def _row(d: dict) -> dict[str, Any]:
    return {
        "id": str(d["_id"]),
        "name": d.get("name") or "",
        "mobile": d.get("mobile") or "",
        "email": d.get("email") or "",
        "role": "admin" if d.get("is_admin") else str(d.get("role") or "user"),
        "is_active": bool(d.get("is_active", True)),
        "sign_in_methods": _methods(d),
        "signed_up_with": "google" if d.get("auth_provider") == "google" else "password",
        "google_linked": bool(d.get("google_sub")),
        "created_at": d.get("created_at"),
        "telegram_linked": bool(d.get("telegram_linked")),
        "referral_code": d.get("referral_code"),
        "updated_at": d.get("updated_at"),
    }


def _oid(value: str) -> ObjectId:
    if not ObjectId.is_valid(value):
        raise HTTPException(status_code=404, detail="User not found")
    return ObjectId(value)


@router.get("")
def list_users(
    q: str = Query(default="", max_length=60),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=25, ge=1, le=100),
    method: str = Query(default="", pattern="^(|google|password)$"),
    _: dict = Depends(_admin),
) -> dict[str, Any]:
    col = get_mongo().raw[USERS_COLLECTION]
    query: dict[str, Any] = {}
    term = q.strip()
    if term:
        rx = re.escape(term)   # escaped: the search box is never a regex
        query["$or"] = [{"name": {"$regex": rx, "$options": "i"}}, {"mobile": {"$regex": rx}}, {"email": {"$regex": rx, "$options": "i"}}]
    if method == "google":
        query["google_sub"] = {"$exists": True}
    elif method == "password":
        query["auth_provider"] = {"$ne": "google"}
    total = col.count_documents(query)
    docs = col.find(query, {"password": 0}).sort("_id", -1).skip(skip).limit(limit)
    # whole-collection counts for the summary chips (not narrowed by the search / filter)
    stats = {
        "all": col.estimated_document_count(),
        "google": col.count_documents({"google_sub": {"$exists": True}}),
        "password": col.count_documents({"auth_provider": {"$ne": "google"}}),
        "disabled": col.count_documents({"is_active": False}),
    }
    return {"users": [_row(d) for d in docs], "total": total, "stats": stats}


@router.get("/check-mobile")
def check_mobile(
    mobile: str = Query(max_length=20),
    exclude_id: str = Query(default="", max_length=40),
    admin: dict = Depends(_admin),
) -> dict[str, Any]:
    db = get_mongo().raw
    ratelimit.enforce(db, f"admin-mobile-check:{admin['_id']}", 120, 60)
    try:
        digits = normalize_mobile(mobile)
    except HTTPException as exc:
        return {"valid": False, "available": False, "message": exc.detail}
    q: dict[str, Any] = {"mobile": digits}
    if ObjectId.is_valid(exclude_id):
        q["_id"] = {"$ne": ObjectId(exclude_id)}
    other = db[USERS_COLLECTION].find_one(q, {"name": 1})
    if other:
        return {"valid": True, "available": False, "message": f"This mobile number is already used by {other.get('name') or 'another user'}."}
    return {"valid": True, "available": True, "message": "Mobile number is available."}


@router.get("/{user_id}")
def get_user(user_id: str, _: dict = Depends(_admin)) -> dict[str, Any]:
    d = get_mongo().raw[USERS_COLLECTION].find_one({"_id": _oid(user_id)}, {"password": 0})
    if not d:
        raise HTTPException(status_code=404, detail="User not found")
    return _row(d)


class UpdateUser(BaseModel):
    name: Optional[str] = Field(default=None, max_length=100)
    mobile: Optional[str] = Field(default=None, max_length=20)
    email: Optional[str] = Field(default=None, max_length=254)
    is_active: Optional[bool] = None


@router.put("/{user_id}")
def update_user(user_id: str, body: UpdateUser, admin: dict = Depends(_admin)) -> dict[str, Any]:
    db = get_mongo().raw
    col = db[USERS_COLLECTION]
    oid = _oid(user_id)
    cur = col.find_one({"_id": oid})
    if not cur:
        raise HTTPException(status_code=404, detail="User not found")
    is_self = oid == admin["_id"]
    if cur.get("is_admin") and not is_self:
        raise HTTPException(status_code=403, detail="Admin accounts can only be changed by the admin themselves.")

    changes: dict[str, Any] = {}
    if body.name is not None:
        name = body.name.strip()
        if not name:
            raise HTTPException(status_code=400, detail="Name is required")
        if name != (cur.get("name") or ""):
            changes["name"] = name
    if body.mobile is not None:
        mobile = normalize_mobile(body.mobile)
        if mobile != (cur.get("mobile") or ""):
            if col.find_one({"mobile": mobile, "_id": {"$ne": oid}}, {"_id": 1}):
                raise HTTPException(status_code=409, detail="This mobile number is already registered to another user.")
            changes["mobile"] = mobile
    if body.email is not None:
        email = normalize_email(body.email)
        if email != (cur.get("email") or "").lower():
            if cur.get("google_sub"):
                raise HTTPException(status_code=409, detail="This user signs in with Google — their email comes from Google and cannot be changed.")
            if col.find_one({"email": email, "_id": {"$ne": oid}}, {"_id": 1}):
                raise HTTPException(status_code=409, detail="This email is already registered to another user.")
            changes["email"] = email
    if body.is_active is not None and body.is_active != bool(cur.get("is_active", True)):
        if is_self:
            raise HTTPException(status_code=400, detail="You cannot deactivate your own account.")
        changes["is_active"] = body.is_active
    if not changes:
        return _row(cur)

    now = datetime.now(timezone.utc).isoformat()
    col.update_one({"_id": oid}, {"$set": {**changes, "updated_at": now, "updated_by": str(admin["_id"])}})
    db[AUDIT_COLLECTION].insert_one({
        "user_id": str(oid), "by": str(admin["_id"]), "by_name": admin.get("name"), "at": now,
        "changes": {k: {"from": cur.get(k), "to": v} for k, v in changes.items()},
    })
    return _row(col.find_one({"_id": oid}, {"password": 0}))


INVESTOR_FIELD = "created_by"   # investors are created by a sub-admin (see api/routers/investors.py)


@router.delete("/{user_id}")
def delete_user(user_id: str, admin: dict = Depends(_admin)) -> dict[str, Any]:
    """Removes the login for good. Admin accounts and your own account can never be deleted here. A sub-admin that
    still has investors must have them removed / moved first. Payment and subscription records are NOT touched
    (they stay for accounting); the account's running free trial is removed. Written to `user_audit_log`."""
    db = get_mongo().raw
    col = db[USERS_COLLECTION]
    oid = _oid(user_id)
    cur = col.find_one({"_id": oid}, {"password": 0})
    if not cur:
        raise HTTPException(status_code=404, detail="User not found")
    if oid == admin["_id"]:
        raise HTTPException(status_code=400, detail="You cannot delete your own account.")
    if cur.get("is_admin"):
        raise HTTPException(status_code=403, detail="Admin accounts cannot be deleted here.")
    if str(cur.get("role") or "") == "subadmin":
        n = col.count_documents({INVESTOR_FIELD: str(oid)})
        if n:
            raise HTTPException(status_code=409, detail=f"This sub-admin still has {n} investor{'s' if n != 1 else ''}. Remove or reassign them first.")
    col.delete_one({"_id": oid})
    db["scanner_trials"].delete_many({"user_id": str(oid)})
    db[AUDIT_COLLECTION].insert_one({
        "user_id": str(oid), "by": str(admin["_id"]), "by_name": admin.get("name"), "at": datetime.now(timezone.utc).isoformat(),
        "action": "deleted", "snapshot": {"name": cur.get("name"), "mobile": cur.get("mobile"), "email": cur.get("email"), "role": cur.get("role")},
    })
    return {"ok": True}
