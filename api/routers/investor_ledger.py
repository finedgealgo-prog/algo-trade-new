"""
routers/investor_ledger.py
──────────────────────────
algo-admin_2 Investors → Investor History (src/pages/Investors/InvestorHistory.tsx): the
sub-admin's own book of investors — who put in how much and when, each month's profit, and the
profit-sharing payouts received. Records only: nothing here touches a broker or a login.

  GET    /algo/investor-ledger                        → {investors: [{…, entries: [...]}]}
  POST   /algo/investor-ledger                        → add {first_name, last_name, annual_income,
                                                          client_share, owner_share, investment_date,
                                                          investment_amount, note}
  PUT    /algo/investor-ledger/{id}                   → update (same fields, all optional)
  DELETE /algo/investor-ledger/{id}                   → remove the investor and their history
  POST   /algo/investor-ledger/{id}/entries           → add {kind, date, month, amount, note}
                                                          kind "investment" | "payout" | "profit";
                                                          a month has one profit: a new one replaces it
  DELETE /algo/investor-ledger/{id}/entries/{entry_id}
  POST   /algo/investor-ledger/{id}/returns           → mark an annual-income return period paid
                                                          {period, period_start, percent, amount, date,
                                                          method, ref, file?: {name, type, data(base64)}};
                                                          sent again for the same period it replaces it
  GET    /algo/investor-ledger/{id}/files/{file_id}   → an uploaded payment proof (image / pdf)

Investor login: a record can be linked (login_id) to one of the sub-admin's investor logins
(user_details role "investor", routers/investors.py). That login then sees it, read-only:
  GET    /algo/investor-ledger/me                     → {investors: [their records], referred: [...]}
  GET    /algo/investor-ledger/me/files/{file_id}     → a payment proof on one of their records

Referral: an investor brought in by another one carries referred_by (that investor's id) and
referral_percent. The referrer gets a one-time bonus = referral_percent of the new investor's
investment, due when the new investor's first return falls due. Its payment is saved on the
referrer (POST …/returns with kind "bonus" and referral_id), like a return.

Two plans: "profit_sharing" (client % / owner % of profit) and "annual_income" (a fixed % a year
on the amount invested, paid every return_term months: 3, 6 or 12).

Profit sharing (high-water mark with loss carry-forward) is worked out in the page from these
entries: the owner's share is taken only on cumulative profit above its previous peak.
"""

from __future__ import annotations

import base64
import binascii
import re
from datetime import datetime, timezone
from typing import Any, Optional

from bson import ObjectId
from bson import Binary
from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel

from api.routers.investors import _require_subadmin, _verified_user
from shared.auth.service import USERS_COLLECTION
from shared.db.mongo import get_mongo

router = APIRouter(prefix="/algo/investor-ledger", tags=["investor-ledger"])

INVESTORS = "investor_ledger"
ENTRIES = "investor_ledger_entries"
FILES = "investor_ledger_files"
KINDS = ("investment", "payout", "profit")
PLANS = ("profit_sharing", "annual_income")
TERMS = (3, 6, 12)
METHODS = ("GPay", "PhonePe", "Paytm", "UPI", "Net banking", "Cash", "Cheque", "Other")
FILE_TYPES = ("image/png", "image/jpeg", "image/webp", "image/gif", "application/pdf")
MAX_FILE = 5 * 1024 * 1024
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def _db():
    return get_mongo().raw


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _owner(user: dict) -> str:
    return str(user["_id"])


def _oid(value: str) -> ObjectId:
    if not ObjectId.is_valid(value):
        raise HTTPException(status_code=404, detail="Not found")
    return ObjectId(value)


def _date(value: Optional[str], field: str) -> str:
    value = (value or "").strip()
    if not DATE_RE.match(value):
        raise HTTPException(status_code=400, detail=f"{field}: use a date (YYYY-MM-DD)")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{field}: not a real date")
    return value


def _investor(investor_id: str, user: dict) -> dict:
    doc = _db()[INVESTORS].find_one({"_id": _oid(investor_id), "owner_id": _owner(user)})
    if not doc:
        raise HTTPException(status_code=404, detail="Investor not found")
    return doc


def _entry_view(e: dict) -> dict[str, Any]:
    out = {"id": str(e["_id"]), "kind": e["kind"], "date": e.get("date", ""), "month": e.get("month", ""),
           "amount": e.get("amount", 0), "note": e.get("note", ""), "created_at": e.get("created_at", "")}
    if e["kind"] == "payout":
        out.update({k: e.get(k, "") for k in ("method", "ref", "file_id", "file_name", "file_type")})
    if e["kind"] in ("return", "bonus"):
        out.update({k: e.get(k, "") for k in ("period", "period_start", "method", "ref", "file_id", "file_name", "file_type", "referral_id")})
        out["percent"] = e.get("percent", 0)
    return out


def _view(doc: dict, entries: list[dict]) -> dict[str, Any]:
    return {
        "id": str(doc["_id"]),
        "first_name": doc.get("first_name", ""),
        "last_name": doc.get("last_name", ""),
        "annual_income": doc.get("annual_income"),
        "plan": doc.get("plan", "profit_sharing"),
        "annual_rate": doc.get("annual_rate"),
        "return_term": doc.get("return_term", 3),
        "referred_by": doc.get("referred_by", ""),
        "login_id": doc.get("login_id", ""),
        "referral_percent": doc.get("referral_percent"),
        "client_share": doc.get("client_share", 65),
        "owner_share": doc.get("owner_share", 35),
        "investment_date": doc.get("investment_date", ""),
        "investment_amount": doc.get("investment_amount", 0),
        "note": doc.get("note", ""),
        "created_at": doc.get("created_at", ""),
        "entries": [_entry_view(e) for e in entries],
    }


class InvestorBody(BaseModel):
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    annual_income: Optional[float] = None
    client_share: Optional[float] = None
    owner_share: Optional[float] = None
    investment_date: Optional[str] = None
    investment_amount: Optional[float] = None
    note: Optional[str] = None
    plan: Optional[str] = None
    annual_rate: Optional[float] = None  # annual income: % a year
    return_term: Optional[int] = None  # annual income: paid every 3 / 6 / 12 months
    referred_by: Optional[str] = None  # the investor who brought this one in; "" = not a referral
    referral_percent: Optional[float] = None  # referrer's one-time bonus, % of this investor's investment
    login_id: Optional[str] = None  # the investor login that sees this record; "" = none


class ProofFile(BaseModel):
    name: str
    type: str
    data: str  # base64


class EntryBody(BaseModel):
    kind: str
    amount: float
    date: Optional[str] = None   # investment / payout: the day it happened
    month: Optional[str] = None  # profit: YYYY-MM (payout: the month it settles, optional)
    note: str = ""
    # payout (profit sharing "pay-in": the client paying the owner's share): how it was paid
    method: str = ""
    ref: str = ""
    file: Optional[ProofFile] = None


def _clean(body: InvestorBody, creating: bool) -> dict:
    out: dict[str, Any] = {}
    if body.first_name is not None:
        if not body.first_name.strip():
            raise HTTPException(status_code=400, detail="Name is required")
        out["first_name"] = body.first_name.strip()[:80]
    elif creating:
        raise HTTPException(status_code=400, detail="Name is required")
    if body.last_name is not None:
        out["last_name"] = body.last_name.strip()[:80]
    if body.annual_income is not None:
        if body.annual_income < 0:
            raise HTTPException(status_code=400, detail="Annual income cannot be negative")
        out["annual_income"] = body.annual_income
    shares = [body.client_share, body.owner_share]
    if any(s is not None for s in shares) or creating:
        client = 65.0 if body.client_share is None else body.client_share
        owner = 100.0 - client if body.owner_share is None else body.owner_share
        if client < 0 or owner < 0 or abs(client + owner - 100) > 1e-6:
            raise HTTPException(status_code=400, detail="Client % and owner % must add up to 100")
        out["client_share"], out["owner_share"] = client, owner
    if body.investment_date is not None or creating:
        out["investment_date"] = _date(body.investment_date, "Investment date")
    if body.investment_amount is not None or creating:
        if not body.investment_amount or body.investment_amount <= 0:
            raise HTTPException(status_code=400, detail="Investment amount must be more than 0")
        out["investment_amount"] = body.investment_amount
    if body.note is not None:
        out["note"] = body.note.strip()[:500]
    if body.plan is not None or creating:
        plan = body.plan or "profit_sharing"
        if plan not in PLANS:
            raise HTTPException(status_code=400, detail="Plan must be annual income or profit sharing")
        out["plan"] = plan
        if plan == "annual_income":
            if not body.annual_rate or body.annual_rate <= 0 or body.annual_rate > 1000:
                raise HTTPException(status_code=400, detail="Annual income %: enter the return % a year")
            if body.return_term not in TERMS:
                raise HTTPException(status_code=400, detail="Return term must be 3, 6 or 12 months")
            out["annual_rate"], out["return_term"] = body.annual_rate, body.return_term
    return out


def _referral(body: InvestorBody, owner: str, self_id: Optional[str]) -> dict:
    if body.referred_by is None:
        return {}
    ref = body.referred_by.strip()
    if not ref:
        return {"referred_by": "", "referral_percent": None}
    if ref == self_id:
        raise HTTPException(status_code=400, detail="An investor cannot refer themselves")
    if not ObjectId.is_valid(ref) or not _db()[INVESTORS].find_one({"_id": ObjectId(ref), "owner_id": owner}, {"_id": 1}):
        raise HTTPException(status_code=400, detail="Choose the investor who referred them")
    pct = body.referral_percent
    if pct is None or pct <= 0 or pct > 100:
        raise HTTPException(status_code=400, detail="Referral bonus %: enter a value between 0 and 100")
    return {"referred_by": ref, "referral_percent": pct}


def _login(body: InvestorBody, user: dict) -> dict:
    if body.login_id is None:
        return {}
    lid = body.login_id.strip()
    if lid and (not ObjectId.is_valid(lid) or not _db()[USERS_COLLECTION].find_one(
            {"_id": ObjectId(lid), "role": "investor", "created_by": _owner(user)}, {"_id": 1})):
        raise HTTPException(status_code=400, detail="Choose one of your investor logins")
    return {"login_id": lid}


@router.get("/logins")
def logins(user: dict = Depends(_require_subadmin)) -> dict:
    """the sub-admin's investor logins a record can be linked to"""
    rows = _db()[USERS_COLLECTION].find({"role": "investor", "created_by": _owner(user)}, {"name": 1, "mobile": 1, "is_active": 1})
    return {"logins": [{"id": str(r["_id"]), "name": r.get("name", ""), "mobile": r.get("mobile", ""), "is_active": r.get("is_active", True)}
                       for r in rows]}


def _require_investor(user: dict = Depends(_verified_user)) -> dict:
    if str(user.get("role") or "") != "investor" or not user.get("_id"):
        raise HTTPException(status_code=403, detail="Only for investor logins")
    return user


PRIVATE = ("note",)  # the sub-admin's own notes on the record stay with them


@router.get("/me")
def my_records(user: dict = Depends(_require_investor)) -> dict:
    """the records linked to this investor login, plus the investors they referred (for the bonus)"""
    db, owner = _db(), str(user.get("created_by") or "")
    docs = list(db[INVESTORS].find({"owner_id": owner, "login_id": str(user["_id"])}).sort("created_at", 1))
    ids = [str(d["_id"]) for d in docs]
    by_investor: dict[str, list[dict]] = {}
    for e in db[ENTRIES].find({"owner_id": owner, "investor_id": {"$in": ids}}).sort([("date", 1), ("created_at", 1)]):
        by_investor.setdefault(e["investor_id"], []).append(e)
    mine = [{k: v for k, v in _view(d, by_investor.get(str(d["_id"]), [])).items() if k not in PRIVATE} for d in docs]
    # people they referred: only what their bonus needs, not those investors' own history
    keep = ("id", "first_name", "last_name", "plan", "annual_rate", "return_term", "client_share", "owner_share",
            "investment_date", "investment_amount", "referred_by", "referral_percent")
    referred = [{**{k: v for k, v in _view(d, []).items() if k in keep}, "entries": [], "note": "", "login_id": ""}
                for d in db[INVESTORS].find({"owner_id": owner, "referred_by": {"$in": ids}})]
    return {"investors": mine, "referred": referred}


@router.get("/me/files/{file_id}")
def my_file(file_id: str, user: dict = Depends(_require_investor)) -> Response:
    owner = str(user.get("created_by") or "")
    ids = [str(d["_id"]) for d in _db()[INVESTORS].find({"owner_id": owner, "login_id": str(user["_id"])}, {"_id": 1})]
    f = _db()[FILES].find_one({"_id": _oid(file_id), "owner_id": owner, "investor_id": {"$in": ids}})
    if not f:
        raise HTTPException(status_code=404, detail="File not found")
    return Response(content=bytes(f["data"]), media_type=f.get("type") or "application/octet-stream",
                    headers={"Cache-Control": "private, max-age=3600"})


@router.get("")
def list_investors(user: dict = Depends(_require_subadmin)) -> dict:
    db, owner = _db(), _owner(user)
    docs = list(db[INVESTORS].find({"owner_id": owner}).sort("created_at", 1))
    by_investor: dict[str, list[dict]] = {}
    for e in db[ENTRIES].find({"owner_id": owner}).sort([("date", 1), ("created_at", 1)]):
        by_investor.setdefault(e["investor_id"], []).append(e)
    return {"investors": [_view(d, by_investor.get(str(d["_id"]), [])) for d in docs]}


@router.post("")
def create_investor(body: InvestorBody, user: dict = Depends(_require_subadmin)) -> dict:
    doc = _clean(body, creating=True)
    doc.update(_referral(body, _owner(user), None))
    doc.update(_login(body, user))
    doc.setdefault("last_name", "")
    doc.update(owner_id=_owner(user), created_at=_now(), updated_at=_now())
    doc["_id"] = _db()[INVESTORS].insert_one(doc).inserted_id
    return {"investor": _view(doc, [])}


@router.put("/{investor_id}")
def update_investor(investor_id: str, body: InvestorBody, user: dict = Depends(_require_subadmin)) -> dict:
    doc = _investor(investor_id, user)
    changes = _clean(body, creating=False)
    changes.update(_referral(body, _owner(user), investor_id))
    changes.update(_login(body, user))
    if changes:
        changes["updated_at"] = _now()
        _db()[INVESTORS].update_one({"_id": doc["_id"]}, {"$set": changes})
    return {"ok": True}


@router.delete("/{investor_id}")
def delete_investor(investor_id: str, user: dict = Depends(_require_subadmin)) -> dict:
    doc = _investor(investor_id, user)
    owner, inv_id = _owner(user), str(doc["_id"])
    # the referrer's bonus for this investor goes with them
    for b in _db()[ENTRIES].find({"owner_id": owner, "kind": "bonus", "referral_id": inv_id}, {"file_id": 1}):
        _drop_file(b.get("file_id"), user)
    _db()[ENTRIES].delete_many({"owner_id": owner, "kind": "bonus", "referral_id": inv_id})
    # whoever they referred stays, without a referrer
    _db()[INVESTORS].update_many({"owner_id": owner, "referred_by": inv_id}, {"$set": {"referred_by": "", "referral_percent": None}})
    _db()[ENTRIES].delete_many({"owner_id": owner, "investor_id": inv_id})
    _db()[FILES].delete_many({"owner_id": owner, "investor_id": inv_id})
    _db()[INVESTORS].delete_one({"_id": doc["_id"]})
    return {"ok": True}


@router.post("/{investor_id}/entries")
def add_entry(investor_id: str, body: EntryBody, user: dict = Depends(_require_subadmin)) -> dict:
    doc = _investor(investor_id, user)
    if body.kind not in KINDS:
        raise HTTPException(status_code=400, detail="Kind must be investment, payout or profit")
    entry: dict[str, Any] = {"owner_id": _owner(user), "investor_id": str(doc["_id"]), "kind": body.kind,
                             "amount": round(float(body.amount), 2), "note": body.note.strip()[:500], "created_at": _now()}
    coll = _db()[ENTRIES]
    if body.kind == "profit":
        month = (body.month or "").strip()
        if not MONTH_RE.match(month):
            raise HTTPException(status_code=400, detail="Choose the month (YYYY-MM)")
        y, m = int(month[:4]), int(month[5:])
        last_day = (datetime(y + (m == 12), m % 12 + 1, 1) - datetime(y, m, 1)).days
        entry.update(month=month, date=f"{month}-{last_day:02d}")
        coll.delete_many({"owner_id": entry["owner_id"], "investor_id": entry["investor_id"], "kind": "profit", "month": month})
    else:
        if entry["amount"] <= 0:
            raise HTTPException(status_code=400, detail="Amount must be more than 0")
        entry["date"] = _date(body.date, "Date")
        if body.month:
            if not MONTH_RE.match(body.month.strip()):
                raise HTTPException(status_code=400, detail="Month must be YYYY-MM")
            entry["month"] = body.month.strip()
    if body.kind == "payout":
        if body.method not in METHODS:
            raise HTTPException(status_code=400, detail="Choose how it was paid")
        if not body.file and not body.ref.strip():
            raise HTTPException(status_code=400, detail="Give the reference number or upload the payment proof")
        entry.update(method=body.method, ref="" if body.file else body.ref.strip()[:120],
                     **(_store_proof(body.file, entry["owner_id"], entry["investor_id"]) if body.file else {}))
    entry["_id"] = coll.insert_one(entry).inserted_id
    return {"entry": _entry_view(entry)}


@router.delete("/{investor_id}/entries/{entry_id}")
def delete_entry(investor_id: str, entry_id: str, user: dict = Depends(_require_subadmin)) -> dict:
    doc = _investor(investor_id, user)
    entry = _db()[ENTRIES].find_one_and_delete({"_id": _oid(entry_id), "owner_id": _owner(user), "investor_id": str(doc["_id"])})
    if not entry:
        raise HTTPException(status_code=404, detail="Entry not found")
    _drop_file(entry.get("file_id"), user)
    return {"ok": True}


def _store_proof(file: ProofFile, owner: str, inv_id: str) -> dict:
    """save an uploaded payment proof → the entry's file fields"""
    if file.type not in FILE_TYPES:
        raise HTTPException(status_code=400, detail="Upload an image (png / jpg / webp) or a pdf")
    try:
        raw = base64.b64decode(file.data.split(",", 1)[-1], validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(status_code=400, detail="The uploaded file could not be read")
    if not raw or len(raw) > MAX_FILE:
        raise HTTPException(status_code=400, detail="File must be under 5 MB")
    fid = _db()[FILES].insert_one({"owner_id": owner, "investor_id": inv_id, "name": file.name[:200],
                                   "type": file.type, "data": Binary(raw), "created_at": _now()}).inserted_id
    return {"file_id": str(fid), "file_name": file.name[:200], "file_type": file.type}


def _drop_file(file_id: Optional[str], user: dict) -> None:
    if file_id and ObjectId.is_valid(file_id):
        _db()[FILES].delete_one({"_id": ObjectId(file_id), "owner_id": _owner(user)})


class ReturnBody(BaseModel):
    period: str  # the period's due date (YYYY-MM-DD): one return per period
    period_start: str
    percent: float
    amount: float
    date: str  # paid on
    method: str
    ref: str = ""
    file: Optional[ProofFile] = None
    keep_file: bool = False  # editing: keep the proof already uploaded
    note: str = ""
    kind: str = "return"  # "bonus": a referral bonus, for the investor in referral_id
    referral_id: str = ""


@router.post("/{investor_id}/returns")
def save_return(investor_id: str, body: ReturnBody, user: dict = Depends(_require_subadmin)) -> dict:
    doc = _investor(investor_id, user)
    if body.kind == "bonus":
        if not ObjectId.is_valid(body.referral_id) or not _db()[INVESTORS].find_one(
                {"_id": ObjectId(body.referral_id), "owner_id": _owner(user), "referred_by": str(doc["_id"])}, {"_id": 1}):
            raise HTTPException(status_code=400, detail="This investor did not refer that one")
    elif body.kind != "return":
        raise HTTPException(status_code=400, detail="Kind must be return or bonus")
    elif doc.get("plan") != "annual_income":
        raise HTTPException(status_code=400, detail="This investor is not on the annual income plan")
    period, start, paid_on = _date(body.period, "Period"), _date(body.period_start, "Period start"), _date(body.date, "Paid on")
    if body.method not in METHODS:
        raise HTTPException(status_code=400, detail="Choose how it was paid")
    if body.percent <= 0 or body.amount <= 0:
        raise HTTPException(status_code=400, detail="Return % and amount must be more than 0")
    owner, inv_id = _owner(user), str(doc["_id"])
    coll = _db()[ENTRIES]
    key = {"referral_id": body.referral_id} if body.kind == "bonus" else {"period": period}
    old = coll.find_one({"owner_id": owner, "investor_id": inv_id, "kind": body.kind, **key})

    file_fields = {"file_id": "", "file_name": "", "file_type": ""}
    if body.file:
        file_fields = _store_proof(body.file, owner, inv_id)
    elif body.keep_file and old and old.get("file_id"):
        file_fields = {k: old.get(k, "") for k in file_fields}
    elif not body.ref.strip():
        raise HTTPException(status_code=400, detail="Give the reference number or upload the payment proof")

    entry: dict[str, Any] = {"owner_id": owner, "investor_id": inv_id, "kind": body.kind, "period": period, "period_start": start,
                             **({"referral_id": body.referral_id} if body.kind == "bonus" else {}),
                             "month": period[:7], "date": paid_on, "percent": round(body.percent, 4), "amount": round(body.amount, 2),
                             "method": body.method, "ref": body.ref.strip()[:120], "note": body.note.strip()[:500],
                             **file_fields, "created_at": old.get("created_at", _now()) if old else _now(), "updated_at": _now()}
    if old:
        coll.delete_one({"_id": old["_id"]})
        if old.get("file_id") and old.get("file_id") != file_fields["file_id"]:
            _drop_file(old.get("file_id"), user)
    entry["_id"] = coll.insert_one(entry).inserted_id
    return {"entry": _entry_view(entry)}


@router.get("/{investor_id}/files/{file_id}")
def get_file(investor_id: str, file_id: str, user: dict = Depends(_require_subadmin)) -> Response:
    doc = _investor(investor_id, user)
    f = _db()[FILES].find_one({"_id": _oid(file_id), "owner_id": _owner(user), "investor_id": str(doc["_id"])})
    if not f:
        raise HTTPException(status_code=404, detail="File not found")
    return Response(content=bytes(f["data"]), media_type=f.get("type") or "application/octet-stream",
                    headers={"Cache-Control": "private, max-age=3600"})
