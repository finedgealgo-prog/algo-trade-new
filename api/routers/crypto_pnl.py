"""
routers/crypto_pnl.py
─────────────────────
Day-wise realized P&L of the connected Delta Exchange account, for algo-admin's
Crypto → PnL Analysis page (CryptoPnlAnalysis.tsx, the crypto "truePnL" report).

  GET /crypto/pnl-accounts                       → [{id, name, ready}] (no secrets)
  GET /crypto/pnl-history?account_id=<id>&tz=utc|ist[&refresh=true]

Accounts live in Mongo `crypto_pnl_accounts` ({name, api_key, api_secret,
enabled, sort_order}); the page's dropdown picks one. Without account_id the
first enabled account is used.

P&L is Delta's own realized pnl per closing order (/v2/orders/history); charges,
deposits and withdrawals come from the wallet ledger (/v2/wallet/transactions), via the shared
features.delta_exchange_client helpers — see build_delta_pnl_history there for
what counts as P&L vs charges. All amounts are USD; `usd_inr_rate` is returned
so the frontend can show ₹.
Deposits/withdrawals come back only under `capital`, never inside `daily`.

Any logged-in user can view it (not admin-only).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query

from features.delta_exchange_client import (
    build_delta_pnl_history,
    fetch_delta_order_history,
    fetch_delta_wallet_transactions,
    get_usd_inr_rate,
)
from shared.auth.dependency import get_current_user
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

router = APIRouter(prefix="/crypto", tags=["crypto-pnl"])

ACCOUNTS_COLLECTION = "crypto_pnl_accounts"


def _enabled_accounts(db) -> list[dict]:
    return list(db[ACCOUNTS_COLLECTION].find({"enabled": True}).sort([("sort_order", 1), ("name", 1)]))


@router.get("/pnl-accounts")
async def crypto_pnl_accounts(user: dict = Depends(get_current_user)) -> dict:
    """Names for the page's account dropdown — never returns keys/secrets."""
    accounts = _enabled_accounts(get_mongo().raw)
    return {
        "status": "success",
        "accounts": [
            {"id": str(a["_id"]), "name": a.get("name", ""), "ready": bool(a.get("api_key") and a.get("api_secret"))}
            for a in accounts
        ],
    }


@router.get("/pnl-history")
async def crypto_pnl_history(
    tz: str = Query(default="utc", pattern="^(utc|ist)$"),
    refresh: bool = Query(default=False),
    account_id: str = Query(default=""),
    user: dict = Depends(get_current_user),
) -> dict:
    db = get_mongo().raw
    rate = get_usd_inr_rate(db)
    accounts = _enabled_accounts(db)
    if account_id:
        account = next((a for a in accounts if str(a["_id"]) == account_id), None) if ObjectId.is_valid(account_id) else None
        if not account:
            raise HTTPException(status_code=404, detail="Unknown account")
    elif accounts:
        account = accounts[0]
    else:
        raise HTTPException(status_code=404, detail="No Delta accounts configured (crypto_pnl_accounts is empty)")
    if not account.get("api_key") or not account.get("api_secret"):
        raise HTTPException(status_code=400, detail=f"{account.get('name')}: API key/secret not set yet in crypto_pnl_accounts")
    creds = {"api_key": account["api_key"], "api_secret": account["api_secret"]}
    try:
        rows, orders = await asyncio.gather(
            asyncio.to_thread(fetch_delta_wallet_transactions, db, force=refresh, creds=creds),
            asyncio.to_thread(fetch_delta_order_history, db, force=refresh, creds=creds),
        )
    except Exception as exc:
        log.warning("[crypto pnl-history] %s", exc)
        raise HTTPException(status_code=502, detail=str(exc))
    # P&L = each closing order's realized pnl (matches Delta's UI), charges =
    # wallet commission rows (broker fee + GST) — see build_delta_pnl_history.
    history = build_delta_pnl_history(rows, tz, orders=orders)
    # Deposits/withdrawals are capital movements, not P&L — they never go into
    # `daily`; they're returned separately under `capital` (each flow + totals)
    # for the page's Capital & Returns section only.
    history.pop("deposits", None)
    history.pop("withdrawals", None)
    return {
        "status": "success",
        "account": {"id": str(account["_id"]), "name": account.get("name", "")},
        "usd_inr_rate": rate,
        **history,
        "capital": _capital_flows(rows, tz),
    }


_IST = timezone(timedelta(hours=5, minutes=30))


def _capital_flows(rows: list[dict], tz: str) -> dict:
    """Every USD deposit/withdrawal on the Delta wallet, oldest first, dated with
    the same UTC/IST day convention as `daily`. Withdrawals are positive amounts."""
    zone = _IST if tz == "ist" else timezone.utc
    flows: list[dict] = []
    for row in rows:
        tx_type = str(row.get("transaction_type") or "")
        if tx_type not in ("deposit", "withdrawal") or str(row.get("asset_symbol") or "") != "USD":
            continue
        try:
            amount = abs(float(row.get("amount") or 0))
            created = datetime.fromisoformat(str(row.get("created_at")).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            continue
        flows.append({
            "date": created.astimezone(zone).strftime("%Y-%m-%d"),
            "time": created.astimezone(zone).strftime("%H:%M"),
            "type": tx_type,
            "amount": round(amount, 6),
        })
    flows.sort(key=lambda f: (f["date"], f["time"]))
    deposits = sum(f["amount"] for f in flows if f["type"] == "deposit")
    withdrawals = sum(f["amount"] for f in flows if f["type"] == "withdrawal")
    return {
        "flows": flows,
        "deposits": round(deposits, 6),
        "withdrawals": round(withdrawals, 6),
        "net_invested": round(deposits - withdrawals, 6),
    }
