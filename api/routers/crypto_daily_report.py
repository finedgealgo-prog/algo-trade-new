"""
routers/crypto_daily_report.py
──────────────────────────────
Crypto → Daily Report: per Delta account (= one investor / user), each day's PnL, charges, net
and % of the account's capital, next to the "Crypto X" day report the admin / sub-admin types in
(Crypto X PnL, capital and lot multiplier for that day).

  GET    /crypto/daily-report?account_id=<id>&tz=utc|ist   → rows + today / overall summary
  GET    /crypto/daily-report/overview?tz=utc|ist          → every account: today / overall net + %   (admin / sub-admin)
  PUT    /crypto/daily-report/entry                        → upsert a Crypto X day in crypto_x_daily {date, cx_pnl, cx_capital?, cx_lot_multiplier?, note}
  DELETE /crypto/daily-report/entry?date=                  → remove one Crypto X day
  PUT    /crypto/daily-report/capital                      → set {account_id, capital_inr} (the base for every %)

Reading follows the PnL Analysis rules (an investor sees only their one account). Crypto X days are one
shared dataset: any admin / sub-admin may add, edit and delete them (changes go to crypto_x_daily itself).
Setting an account's capital needs admin, or the sub-admin whose investor owns the account.

Day = `tz`: "trade" (default) = trading day 5:30 PM IST → next 5:29 PM IST; "utc" / "ist" = calendar days.
Money in this report is INR (Delta USD × the platform's usd_inr_rate). Capital defaults to the
account's net deposits when the admin hasn't set one.
Mongo: crypto_x_daily / crypto_x_meta / crypto_x_monthly (Crypto X), crypto_daily_report_settings ({account_id, capital_inr}).
"""

from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from api.routers.crypto_pnl import _accounts_for, _capital_flows, _pick_account, _enabled_accounts
from features.delta_exchange_client import TRADE_DAY_TZ, build_delta_pnl_history, get_usd_inr_rate
from shared.auth.dependency import get_current_user
from shared.auth.service import USERS_COLLECTION
from shared.brokers.delta.pnl_store import ensure_synced, load_rows
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

router = APIRouter(prefix="/crypto/daily-report", tags=["crypto-daily-report"])

SETTINGS = "crypto_daily_report_settings"
_IST = timezone(timedelta(hours=5, minutes=30))
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _is_editor(user: dict) -> bool:
    return bool(user.get("is_admin")) or str(user.get("role") or "") == "subadmin"


def _can_edit(db, user: dict, account_id: str) -> bool:
    if user.get("is_admin"):
        return True
    if str(user.get("role") or "") != "subadmin":
        return False
    # a sub-admin edits only the accounts of the investors they created
    return bool(db[USERS_COLLECTION].find_one({"role": "investor", "created_by": str(user.get("_id")), "pnl_account_id": account_id}, {"_id": 1}))


def _require_edit(db, user: dict, account_id: str) -> None:
    if not account_id or not _can_edit(db, user, account_id):
        raise HTTPException(status_code=403, detail="Only an admin or the account's sub-admin can edit the daily report")


def _editable_accounts(db, user: dict) -> list[dict]:
    accounts = _enabled_accounts(db)
    if user.get("is_admin"):
        return accounts
    mine = {
        str(u.get("pnl_account_id") or "")
        for u in db[USERS_COLLECTION].find({"role": "investor", "created_by": str(user.get("_id"))}, {"pnl_account_id": 1})
    }
    return [a for a in accounts if str(a["_id"]) in mine]


def _today(tz: str) -> str:
    return datetime.now(TRADE_DAY_TZ if tz == "trade" else _IST if tz == "ist" else timezone.utc).strftime("%Y-%m-%d")


def _last_complete_day(tz: str) -> str:
    """The newest day that has fully finished (the day running right now is still open)."""
    return (datetime.strptime(_today(tz), "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")


def _pct(value: float, base: float) -> float:
    return round(value / base * 100, 4) if base else 0.0


def _ledger(db, account_id: str, tz: str) -> tuple[list[dict], dict]:
    """(daily rows in USD, capital flows) from the stored Delta ledger."""
    rows, orders = load_rows(db, account_id)
    history = build_delta_pnl_history(rows, tz, orders=orders)
    # the day still running isn't a finished day yet: leave it out of every figure until it closes
    done = _last_complete_day(tz)
    daily = [d for d in history.get("daily", []) if d["date"] <= done]
    return daily, _capital_flows(rows, "ist" if tz == "trade" else tz)


def _capital_inr(db, account_id: str, flows: dict, rate: float) -> tuple[float, str]:
    doc = db[SETTINGS].find_one({"account_id": account_id}) or {}
    if float(doc.get("capital_inr") or 0) > 0:
        return float(doc["capital_inr"]), "set"
    return round(max(float(flows.get("net_invested") or 0), 0) * rate, 2), "deposits"


def _summary(days: list[dict], capital: float, today: str, rate: float) -> dict:
    gross = sum(d["pnl"] for d in days) * rate
    charges = sum(d["charges"] for d in days) * rate
    net = gross - charges
    t = next((d for d in days if d["date"] == today), None)
    t_gross = (t["pnl"] * rate) if t else 0.0
    t_charges = (t["charges"] * rate) if t else 0.0
    return {
        "capital": round(capital, 2),
        "today": {"date": today, "gross": round(t_gross, 2), "charges": round(t_charges, 2), "net": round(t_gross - t_charges, 2), "pct": _pct(t_gross - t_charges, capital)},
        "overall": {"gross": round(gross, 2), "charges": round(charges, 2), "net": round(net, 2), "pct": _pct(net, capital)},
    }


@router.get("")
async def daily_report(
    account_id: str = Query(default=""),
    tz: str = Query(default="trade", pattern="^(utc|ist|trade)$"),
    user: dict = Depends(get_current_user),
) -> dict:
    db = get_mongo().raw
    account = _pick_account(_accounts_for(db, user), account_id)
    acct_id = str(account["_id"])
    rate = get_usd_inr_rate(db)
    if account.get("api_key") and account.get("api_secret"):
        creds = {"api_key": account["api_key"], "api_secret": account["api_secret"]}
        try:  # same non-blocking sync PnL Analysis uses; stored data is served when Delta is slow
            await asyncio.to_thread(ensure_synced, db, acct_id, creds)
        except Exception as exc:  # noqa: BLE001
            log.warning("[crypto daily-report] sync %s: %s", acct_id, exc)
    days, flows = await asyncio.to_thread(_ledger, db, acct_id, tz)
    capital, capital_source = _capital_inr(db, acct_id, flows, rate)
    # Crypto X: one shared dataset in Mongo (crypto_x_daily / crypto_x_meta), edited from this page
    meta = db["crypto_x_meta"].find_one({"_id": "main"})
    cx = {d["date"]: d for d in db["crypto_x_daily"].find({}, {"_id": 0})} if meta else {}
    meta_cap = float(meta.get("capital") or 0) if meta else 0.0
    meta_lot = meta.get("lot_multiplier") if meta else None

    by_day = {d["date"]: d for d in days}
    out: list[dict] = []
    cum = 0.0
    for date in sorted(set(by_day) | set(cx)):
        d = by_day.get(date)
        gross = (d["pnl"] * rate) if d else 0.0
        charges = (d["charges"] * rate) if d else 0.0
        net = gross - charges
        cum += net
        x = cx.get(date)
        cx_pnl = x["pnl"] if x else None
        cx_cap = float(x.get("capital") or meta_cap) if x else 0.0
        cx_lot = (x.get("lot_multiplier") or meta_lot) if x else None
        out.append({
            "date": date,
            "gross": round(gross, 2), "charges": round(charges, 2), "net": round(net, 2),
            "pct": _pct(net, capital),
            "cum_net": round(cum, 2), "cum_pct": _pct(cum, capital),
            "trades": int(d.get("trades", 0)) if d else 0,
            "cx_pnl": cx_pnl,
            "cx_capital": cx_cap or None,
            "cx_lot_multiplier": cx_lot,
            "cx_pct": _pct(float(cx_pnl), cx_cap) if cx_pnl is not None and cx_cap else None,
            "cx_source": ("edited" if x.get("updated_by") else "sheet") if x else "",
            "note": (x.get("note") or "") if x else "",
        })
    return {
        "status": "success",
        "account": {"id": acct_id, "name": account.get("name", "")},
        "usd_inr_rate": rate,
        "tz": tz,
        "capital_source": capital_source,
        "can_edit": _can_edit(db, user, acct_id),
        "can_edit_cx": _is_editor(user),
        "summary": _summary(days, capital, _last_complete_day(tz), rate),
        "crypto_x": {
            "name": meta.get("name", "Crypto X"), "capital": meta.get("capital"), "base_capital": meta.get("base_capital"),
            "lot_multiplier": meta.get("lot_multiplier"), "note": meta.get("note", ""), "first_date": meta.get("first_date"),
            "last_date": meta.get("last_date"), "total_pnl": meta.get("total_pnl"),
            "total_pct": _pct(float(meta.get("total_pnl") or 0), float(meta.get("capital") or 0)),
            "monthly": list(db["crypto_x_monthly"].find({}, {"_id": 0}).sort("month", 1)),
        } if meta else None,
        "rows": out,
    }


@router.get("/overview")
async def overview(tz: str = Query(default="trade", pattern="^(utc|ist|trade)$"), user: dict = Depends(get_current_user)) -> dict:
    if not _is_editor(user):
        raise HTTPException(status_code=403, detail="Admin or sub-admin only")
    db = get_mongo().raw
    rate = get_usd_inr_rate(db)
    today = _last_complete_day(tz)
    accounts = []
    for a in _editable_accounts(db, user):
        acct_id = str(a["_id"])
        try:
            days, flows = await asyncio.to_thread(_ledger, db, acct_id, tz)
        except Exception as exc:  # noqa: BLE001
            log.warning("[crypto daily-report] overview %s: %s", acct_id, exc)
            days, flows = [], {}
        capital, source = _capital_inr(db, acct_id, flows, rate)
        accounts.append({"id": acct_id, "name": a.get("name", ""), "capital_source": source, **_summary(days, capital, today, rate)})
    return {"status": "success", "usd_inr_rate": rate, "tz": tz, "accounts": accounts}


class EntryIn(BaseModel):
    date: str
    cx_pnl: float
    cx_capital: Optional[float] = None
    cx_lot_multiplier: Optional[float] = None
    note: str = ""


class CapitalIn(BaseModel):
    account_id: str
    capital_inr: float


def _refresh_crypto_x(db, date: str) -> None:
    """After a day changes: re-total the meta row and that day's month."""
    days = list(db["crypto_x_daily"].find({}, {"date": 1, "pnl": 1}))
    meta = db["crypto_x_meta"].find_one({"_id": "main"}) or {}
    capital = float(meta.get("capital") or 0)
    dates = sorted(d["date"] for d in days)
    db["crypto_x_meta"].update_one({"_id": "main"}, {"$set": {
        "total_pnl": round(sum(d["pnl"] for d in days), 2), "first_date": dates[0] if dates else "", "last_date": dates[-1] if dates else "",
    }}, upsert=True)
    month = date[:7]
    pnl = round(sum(d["pnl"] for d in days if d["date"][:7] == month), 2)
    if any(d["date"][:7] == month for d in days):
        db["crypto_x_monthly"].update_one({"month": month}, {"$set": {"pnl": pnl, "roi_pct": _pct(pnl, capital)}}, upsert=True)
    else:
        db["crypto_x_monthly"].delete_one({"month": month})


def _require_cx_editor(user: dict) -> None:
    if not _is_editor(user):
        raise HTTPException(status_code=403, detail="Only an admin or sub-admin can edit Crypto X data")


@router.put("/entry")
def save_entry(payload: EntryIn, user: dict = Depends(get_current_user)) -> dict:
    """Add or update one Crypto X day — written to crypto_x_daily itself (shared by every account's report)."""
    _require_cx_editor(user)
    db = get_mongo().raw
    if not _DATE.match(payload.date):
        raise HTTPException(status_code=400, detail="Date must be YYYY-MM-DD")
    meta = db["crypto_x_meta"].find_one({"_id": "main"}) or {}
    capital = float(payload.cx_capital or meta.get("capital") or 0)
    doc = {
        "date": payload.date, "month": datetime.strptime(payload.date, "%Y-%m-%d").strftime("%b"), "pnl": round(payload.cx_pnl, 2),
        "ret_pct": _pct(payload.cx_pnl, capital), "note": payload.note.strip()[:300],
        "updated_by": str(user.get("_id")), "updated_at": datetime.now(timezone.utc),
    }
    # only a day with its own capital / lot multiplier stores them; the rest follow crypto_x_meta
    unset = {}
    for key, val in (("capital", payload.cx_capital), ("lot_multiplier", payload.cx_lot_multiplier)):
        if val is not None and val != meta.get(key):
            doc[key] = val
        else:
            unset[key] = ""
    db["crypto_x_daily"].update_one({"date": payload.date}, {"$set": doc, **({"$unset": unset} if unset else {})}, upsert=True)
    _refresh_crypto_x(db, payload.date)
    return {"status": "success"}


@router.delete("/entry")
def delete_entry(date: str, user: dict = Depends(get_current_user)) -> dict:
    """Remove one Crypto X day from crypto_x_daily."""
    _require_cx_editor(user)
    db = get_mongo().raw
    db["crypto_x_daily"].delete_one({"date": date})
    _refresh_crypto_x(db, date)
    return {"status": "success"}


@router.put("/capital")
def save_capital(payload: CapitalIn, user: dict = Depends(get_current_user)) -> dict:
    db = get_mongo().raw
    _require_edit(db, user, payload.account_id)
    if payload.capital_inr < 0:
        raise HTTPException(status_code=400, detail="Capital can't be negative")
    db[SETTINGS].update_one(
        {"account_id": payload.account_id},
        {"$set": {"capital_inr": payload.capital_inr, "updated_by": str(user.get("_id")), "updated_at": datetime.now(timezone.utc)}},
        upsert=True,
    )
    return {"status": "success"}
