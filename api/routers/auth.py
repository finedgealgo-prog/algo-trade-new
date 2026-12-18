"""
routers/auth.py
────────────────
Route-compatible with the old algo.trade's /algo/auth/register|login|me
(api.py:2052-2080) — same paths, same request/response JSON shape — so
algo-admin/algo-admin-v2/algo-admin-old-menu need zero changes for this
endpoint group at cutover. Internals (shared/auth/service.py) are fully
rewritten; only the external contract is preserved.

NOT ported here: the `algo_shard` routing cookie the old handlers set
(_set_shard_routing_cookie) — that's tied to the old system's nginx
shard-routing setup, which algo-2_0 doesn't have yet. Revisit if/when
algo-2_0 needs multi-instance routing.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import re
import secrets

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field
from typing import Optional

from shared.auth import google as google_auth
from shared.auth import ratelimit

from shared.auth.dependency import get_current_user
from shared.auth.service import (
    authenticate_user,
    create_access_token,
    decode_access_token,
    get_user_by_id,
    hash_password,
    normalize_mobile,
    normalize_email,
    public_user,
    register_user,
    verify_password,
    USERS_COLLECTION,
)
from shared.db.mongo import get_mongo
from shared.plans.service import start_signup_trial

# Same collection old algo.trade's shared/features/payment.py (payment_router,
# mounted at /algo) reads for GET /auth/subscriptions.
SUBSCRIPTIONS_COLLECTION = "user_subscriptions"

router = APIRouter(prefix="/algo/auth", tags=["auth"])


# Length caps: bcrypt hashing a multi-MB "password" is a cheap CPU-DoS.
class RegisterRequest(BaseModel):
    mobile: str = Field(max_length=20)
    name: str = Field(max_length=100)
    email: str = Field(max_length=254)
    password: str = Field(max_length=128)
    referral_code: Optional[str] = Field(default=None, max_length=64)


class LoginRequest(BaseModel):
    mobile: str = Field(max_length=20)
    password: str = Field(max_length=128)


# ── abuse limits (per IP / per account) ──────────────────────────────────────
LOGIN_IP_LIMIT, LOGIN_IP_WINDOW = 30, 300          # 30 login requests / 5 min / IP
LOGIN_FAIL_LIMIT, LOGIN_FAIL_WINDOW = 5, 900       # 5 wrong passwords / 15 min per (mobile, IP)
LOGIN_ACCT_FAIL_LIMIT, LOGIN_ACCT_FAIL_WINDOW = 20, 3600   # 20 wrong passwords / hour per mobile, any IP
REGISTER_IP_LIMIT, REGISTER_IP_WINDOW = 10, 3600   # 10 sign-ups / hour / IP
GOOGLE_IP_LIMIT, GOOGLE_IP_WINDOW = 30, 300        # 30 Google attempts / 5 min / IP
PWCHANGE_FAIL_LIMIT, PWCHANGE_FAIL_WINDOW = 5, 900 # 5 wrong old-passwords / 15 min / user


def _no_store(response: Response) -> None:
    """Token-bearing responses must never be cached by browsers/proxies."""
    response.headers["Cache-Control"] = "no-store"
    response.headers["Pragma"] = "no-cache"


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: dict[str, Any]


@router.post("/register", response_model=TokenResponse)
def register(payload: RegisterRequest, request: Request, response: Response) -> TokenResponse:
    mongo = get_mongo()
    ratelimit.enforce(mongo.raw, f"register:ip:{ratelimit.client_ip(request)}", REGISTER_IP_LIMIT, REGISTER_IP_WINDOW)
    doc = register_user(mongo, payload.model_dump())
    start_signup_trial(str(doc["_id"]))
    token = create_access_token(str(doc["_id"]), doc["mobile"])
    _no_store(response)
    return TokenResponse(access_token=token, user=public_user(doc))


@router.get("/check-availability")
def check_availability(request: Request, mobile: str = "", email: str = "") -> dict[str, Any]:
    """Sign-up form helper: is this mobile / email already registered? Public (the visitor has no account yet), so it is
    strictly rate-limited per IP — otherwise it could be used to test which numbers / emails have an account."""
    db = get_mongo().raw
    ratelimit.enforce(db, f"availability:ip:{ratelimit.client_ip(request)}", 30, 60)
    out: dict[str, Any] = {}
    users = db[USERS_COLLECTION]
    if mobile.strip():
        try:
            m = normalize_mobile(mobile[:20])
            taken = users.find_one({"mobile": m}, {"_id": 1}) is not None
            out["mobile"] = {"valid": True, "available": not taken,
                             "message": "This mobile number is already registered. Sign in instead." if taken else "Mobile number is available."}
        except HTTPException as exc:
            out["mobile"] = {"valid": False, "available": False, "message": exc.detail}
    if email.strip():
        try:
            e = normalize_email(email[:254])
            taken = users.find_one({"email": e}, {"_id": 1}) is not None
            out["email"] = {"valid": True, "available": not taken,
                            "message": "This email is already registered. Sign in instead." if taken else "Email is available."}
        except HTTPException as exc:
            out["email"] = {"valid": False, "available": False, "message": exc.detail}
    return out


@router.post("/login", response_model=TokenResponse)
def login(payload: LoginRequest, request: Request, response: Response) -> TokenResponse:
    mongo = get_mongo()
    db = mongo.raw
    ip = ratelimit.client_ip(request)
    digits = re.sub(r"\D", "", payload.mobile or "")[-10:]
    pair_key, acct_key = f"loginfail:{digits}:{ip}", f"loginfail:acct:{digits}"

    ratelimit.enforce(db, f"login:ip:{ip}", LOGIN_IP_LIMIT, LOGIN_IP_WINDOW)
    # Locked out? Refuse BEFORE checking the password, so a brute-forcer gets no
    # signal (and burns no bcrypt time) once the limit is hit.
    locked = (ratelimit.blocked(db, pair_key, LOGIN_FAIL_LIMIT, LOGIN_FAIL_WINDOW)
              or ratelimit.blocked(db, acct_key, LOGIN_ACCT_FAIL_LIMIT, LOGIN_ACCT_FAIL_WINDOW))
    if locked:
        raise locked
    try:
        doc = authenticate_user(mongo, payload.mobile, payload.password)
    except HTTPException as exc:
        if exc.status_code == 401:
            ratelimit.hit(db, pair_key, LOGIN_FAIL_WINDOW)
            ratelimit.hit(db, acct_key, LOGIN_ACCT_FAIL_WINDOW)
        raise
    ratelimit.reset(db, pair_key, LOGIN_FAIL_WINDOW)
    token = create_access_token(str(doc["_id"]), doc["mobile"])
    _no_store(response)
    return TokenResponse(access_token=token, user=public_user(doc))


# ── Sign in with Google ──────────────────────────────────────────────────────
class GoogleLoginRequest(BaseModel):
    credential: str = Field(max_length=4096)   # Google ID token (JWT)
    nonce: str = Field(max_length=200)         # the one we issued via GET /google/nonce


class GoogleCompleteRequest(BaseModel):
    signup_token: str = Field(max_length=2048)
    mobile: str = Field(max_length=20)


@router.get("/google/nonce")
def google_nonce(request: Request, response: Response) -> dict[str, str]:
    """Single-use, 5-minute, server-signed nonce. The page hands it to Google, Google
    embeds it in the ID token, and /google refuses any token whose nonce wasn't issued
    here or was already used → stolen/replayed tokens don't work."""
    ratelimit.enforce(get_mongo().raw, f"gnonce:ip:{ratelimit.client_ip(request)}", 60, 300)
    _no_store(response)
    return {"nonce": google_auth.issue_nonce()}


@router.post("/google")
def google_login(payload: GoogleLoginRequest, request: Request, response: Response) -> dict[str, Any]:
    db = get_mongo().raw
    ratelimit.enforce(db, f"google:ip:{ratelimit.client_ip(request)}", GOOGLE_IP_LIMIT, GOOGLE_IP_WINDOW)
    identity = google_auth.verify_google_credential(payload.credential, payload.nonce)
    google_auth.consume_once(db, f"nonce:{payload.nonce}", google_auth.NONCE_TTL_S)
    _no_store(response)

    users = db[USERS_COLLECTION]
    doc = users.find_one({"google_sub": identity["sub"]})
    if not doc:
        doc = users.find_one({"email": identity["email"]})
        if doc:
            existing_sub = doc.get("google_sub")
            if existing_sub and existing_sub != identity["sub"]:
                raise HTTPException(status_code=409, detail="This email is linked to a different Google account")
            if not doc.get("is_admin"):
                users.update_one({"_id": doc["_id"], "google_sub": {"$exists": False}},
                                 {"$set": {"google_sub": identity["sub"], "google_linked_at": datetime.now(timezone.utc).isoformat()}})
    if doc:
        # Admin accounts are password-only: Google login must never be a way into them.
        if doc.get("is_admin"):
            raise HTTPException(status_code=403, detail="Admin accounts must sign in with mobile and password")
        if not doc.get("is_active", True):
            raise HTTPException(status_code=403, detail="Account is disabled")
        token = create_access_token(str(doc["_id"]), doc.get("mobile") or "")
        return {"access_token": token, "token_type": "bearer", "user": public_user(doc)}

    # Brand-new person: Google proved who they are, but the app identifies users by mobile.
    return {
        "needs_mobile": True,
        "signup_token": google_auth.issue_signup_token(identity),
        "email": identity["email"],
        "name": identity["name"],
    }


@router.post("/google/complete", response_model=TokenResponse)
def google_complete(payload: GoogleCompleteRequest, request: Request, response: Response) -> TokenResponse:
    db = get_mongo().raw
    ratelimit.enforce(db, f"gcomplete:ip:{ratelimit.client_ip(request)}", 10, 3600)
    claims = google_auth.read_signup_token(payload.signup_token)
    mobile = normalize_mobile(payload.mobile)
    google_auth.consume_once(db, f"signup:{claims['jti']}", google_auth.SIGNUP_TOKEN_TTL_S)

    users = db[USERS_COLLECTION]
    if users.find_one({"mobile": mobile}, {"_id": 1}):
        raise HTTPException(status_code=409, detail="Mobile number is already registered. Sign in with your password instead.")
    if users.find_one({"$or": [{"email": claims["email"]}, {"google_sub": claims["sub"]}]}, {"_id": 1}):
        raise HTTPException(status_code=409, detail="This account is already registered. Please sign in.")

    doc = {
        "mobile": mobile,
        "country_code": "+91",
        "name": claims["name"],
        "email": claims["email"],
        # Google-only account: random unguessable password (nobody knows it), so the
        # mobile+password form can never be used to get in until the user sets one.
        "password": hash_password(secrets.token_urlsafe(32)),
        "google_sub": claims["sub"],
        "auth_provider": "google",
        "referral_code": None,
        "is_active": True,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    doc["_id"] = users.insert_one(doc).inserted_id
    start_signup_trial(str(doc["_id"]))
    _no_store(response)
    return TokenResponse(access_token=create_access_token(str(doc["_id"]), mobile), user=public_user(doc))


@router.get("/me")
def me(user: dict[str, Any] = Depends(get_current_user)) -> dict[str, Any]:
    return public_user(user)


@router.get("/subscriptions")
def subscriptions(user: dict[str, Any] = Depends(get_current_user)) -> list[dict[str, Any]]:
    """Ported from old algo.trade's shared/features/payment.py get_subscriptions
    (mounted there as GET /algo/auth/subscriptions) — same collection, same
    lazy expiry-on-read behavior, same response shape."""
    db = get_mongo().raw
    user_id = str(user["_id"])
    now = datetime.now(timezone.utc).isoformat()

    docs = list(db[SUBSCRIPTIONS_COLLECTION].find({"user_id": user_id}))
    result = []
    for d in docs:
        status = d.get("status", "active")
        expires_at = d.get("expires_at")
        if status == "active" and expires_at and expires_at < now:
            status = "expired"
            db[SUBSCRIPTIONS_COLLECTION].update_one({"_id": d["_id"]}, {"$set": {"status": "expired"}})
        result.append({
            "id": str(d["_id"]),
            "feature": d.get("feature"),
            "plan_id": d.get("plan_id"),
            "plan_name": d.get("plan_name"),
            "status": status,
            "expires_at": expires_at,
            "created_at": d.get("created_at"),
        })
    return result


class ChangePasswordRequest(BaseModel):
    old_password: str = Field(max_length=128)
    new_password: str = Field(max_length=128)


@router.post("/change-password")
def change_password(payload: ChangePasswordRequest, authorization: Optional[str] = Header(None)) -> dict[str, Any]:
    """The logged-in user changes their own password: the old one must match, the new one replaces it
    (bcrypt hash in user_details.password). The token signature is always checked here, whatever
    AUTH_ENFORCEMENT_ENABLED says — this must never run for an anonymous caller."""
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing authentication token")
    claims = decode_access_token(authorization.split(" ", 1)[1].strip())
    mongo = get_mongo()
    user = get_user_by_id(mongo, str(claims.get("sub") or ""))
    if not user:
        raise HTTPException(status_code=401, detail="User not found")
    pw_key = f"pwchange:{user['_id']}"
    locked = ratelimit.blocked(mongo.raw, pw_key, PWCHANGE_FAIL_LIMIT, PWCHANGE_FAIL_WINDOW)
    if locked:
        raise locked
    if not verify_password(payload.old_password, str(user.get("password") or "")):
        ratelimit.hit(mongo.raw, pw_key, PWCHANGE_FAIL_WINDOW)
        raise HTTPException(status_code=400, detail="Old password is incorrect")
    if len(payload.new_password) < 6:
        raise HTTPException(status_code=400, detail="New password must be at least 6 characters")
    if payload.new_password == payload.old_password:
        raise HTTPException(status_code=400, detail="New password must be different from the old one")
    mongo.raw[USERS_COLLECTION].update_one(
        {"_id": user["_id"]},
        {"$set": {"password": hash_password(payload.new_password), "password_changed_at": datetime.now(timezone.utc).isoformat()}},
    )
    return {"status": "success", "message": "Password changed"}
