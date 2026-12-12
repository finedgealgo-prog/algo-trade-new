"""
routers/crypto_pnl.py
─────────────────────
Day-wise realized P&L of the connected Delta Exchange account, for algo-admin's
Crypto → PnL Analysis page (CryptoPnlAnalysis.tsx, the crypto "truePnL" report).

  GET /crypto/pnl-accounts                       → [{id, name, ready}] (no secrets)
  GET /crypto/pnl-history?account_id=<id>&tz=utc|ist[&refresh=true]
  GET /crypto/pnl-positions?account_id=<id>      → live open positions (Positions page)

Investors (role=investor) only ever see their one assigned account — any other
account_id is refused (403); see _accounts_for.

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
import threading
import time

import requests
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query

from features.delta_exchange_client import (
    DELTA_CONTRACT_VALUE,
    DELTA_REST_BASE,
    _parse_option_symbol,
    _signed_headers,
    build_delta_pnl_history,
    get_usd_inr_rate,
)
from shared.brokers.delta.pnl_store import ensure_synced, load_rows
from shared.auth.dependency import get_current_user
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

router = APIRouter(prefix="/crypto", tags=["crypto-pnl"])

ACCOUNTS_COLLECTION = "crypto_pnl_accounts"


def _enabled_accounts(db) -> list[dict]:
    return list(db[ACCOUNTS_COLLECTION].find({"enabled": True}).sort([("sort_order", 1), ("name", 1)]))


def _accounts_for(db, user: dict) -> list[dict]:
    """Accounts this user may see. An investor (role=investor, created on the
    Investors page) gets only the one account assigned to them; everyone else
    keeps seeing every enabled account, as before."""
    accounts = _enabled_accounts(db)
    if str(user.get("role") or "") == "investor":
        assigned = str(user.get("pnl_account_id") or "")
        return [a for a in accounts if str(a["_id"]) == assigned]
    return accounts


def _pick_account(accounts: list[dict], account_id: str) -> dict:
    if account_id:
        account = next((a for a in accounts if str(a["_id"]) == account_id), None) if ObjectId.is_valid(account_id) else None
        if not account:
            raise HTTPException(status_code=403, detail="This account isn't available to you")
        return account
    if accounts:
        return accounts[0]
    raise HTTPException(status_code=404, detail="No Delta account is available for this login")


@router.get("/pnl-accounts")
async def crypto_pnl_accounts(user: dict = Depends(get_current_user)) -> dict:
    """Names for the page's account dropdown — never returns keys/secrets."""
    accounts = _accounts_for(get_mongo().raw, user)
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
    full: bool = Query(default=False),
    account_id: str = Query(default=""),
    user: dict = Depends(get_current_user),
) -> dict:
    db = get_mongo().raw
    rate = get_usd_inr_rate(db)
    account = _pick_account(_accounts_for(db, user), account_id)
    if not account.get("api_key") or not account.get("api_secret"):
        raise HTTPException(status_code=400, detail=f"{account.get('name')}: API key/secret not set yet in crypto_pnl_accounts")
    creds = {"api_key": account["api_key"], "api_secret": account["api_secret"]}
    # History comes from our own Mongo store (crypto_pnl_* collections). Only rows newer than what's
    # stored are pulled from Delta; `refresh` forces that incremental sync now, `full` re-downloads
    # the whole history. See shared/brokers/delta/pnl_store.py.
    acct_id = str(account["_id"])
    # The wallet balance is a live Delta call, so it runs alongside the database work.
    wallet_task = asyncio.create_task(asyncio.to_thread(_wallet_cached, creds, refresh or full))
    try:
        sync = await asyncio.to_thread(ensure_synced, db, acct_id, creds, refresh=refresh, full=full)
        rows, orders = await asyncio.to_thread(load_rows, db, acct_id)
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
        "sync": sync,
        "wallet": await wallet_task,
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


_WALLET_TTL_SECONDS = 30
_wallet_cache: dict[str, tuple[float, dict]] = {}  # api_key → (fetched at, balance)


def _wallet_cached(creds: dict, force: bool = False) -> dict | None:
    """Last known balance at once; an old one is refreshed in the background. Waits on Delta only
    when nothing is cached yet or `force` (the Refresh button)."""
    key = creds["api_key"]

    def fetch() -> dict | None:
        wallet = _wallet_now(creds)
        if wallet is not None:
            _wallet_cache[key] = (time.time(), wallet)
        return wallet

    cached = _wallet_cache.get(key)
    if force or not cached:
        return fetch()
    if time.time() - cached[0] > _WALLET_TTL_SECONDS:
        threading.Thread(target=fetch, daemon=True).start()
    return cached[1]


def _wallet_now(creds: dict) -> dict | None:
    """The account's live USD wallet from Delta (/v2/wallet/balances) — the same
    balance the Delta app shows as current capital. None if the call fails, so the
    page falls back to invested + net PnL."""
    path = "/v2/wallet/balances"
    try:
        headers = _signed_headers("GET", path, "", "", creds["api_key"], creds["api_secret"])
        data = requests.get(f"{DELTA_REST_BASE}{path}", headers=headers, timeout=10).json()
        if not data.get("success"):
            return None
        for w in data.get("result") or []:
            if str(w.get("asset_symbol") or "") == "USD":
                return {
                    "balance_usd": float(w.get("balance") or 0),
                    "available_usd": float(w.get("available_balance") or 0),
                }
    except Exception as exc:  # noqa: BLE001
        log.warning("[crypto pnl-history] wallet balance unavailable: %s", exc)
    return None


@router.get("/pnl-positions")
async def crypto_pnl_positions(account_id: str = Query(default=""), user: dict = Depends(get_current_user)) -> dict:
    """Open positions on the account, straight from Delta's /v2/positions/margined,
    signed with that account's own key (same call fetch_delta_open_positions makes for
    the trading account). Prices are Delta's raw per-1-coin quotes; pnl_usd uses the
    contract value (BTC 0.001, ETH 0.01) like the rest of the crypto code."""
    db = get_mongo().raw
    account = _pick_account(_accounts_for(db, user), account_id)
    if not account.get("api_key") or not account.get("api_secret"):
        raise HTTPException(status_code=400, detail=f"{account.get('name')}: API key/secret not set yet")
    path = "/v2/positions/margined"

    def fetch() -> dict:
        headers = _signed_headers("GET", path, "", "", account["api_key"], account["api_secret"])
        return requests.get(f"{DELTA_REST_BASE}{path}", headers=headers, timeout=10).json()

    try:
        data = await asyncio.to_thread(fetch)
    except Exception as exc:
        log.warning("[crypto pnl-positions] %s", exc)
        raise HTTPException(status_code=502, detail=f"Delta positions request failed: {exc}")
    if not data.get("success"):
        error = data.get("error") or {}
        detail = error.get("code") if isinstance(error, dict) else str(error)
        context = error.get("context") if isinstance(error, dict) else None
        raise HTTPException(status_code=502, detail=f"Delta rejected the positions request: {detail}{f' ({context})' if context else ''}")

    positions = []
    for p in data.get("result") or []:
        size = float(p.get("size") or 0)
        if not size:
            continue
        symbol = str(p.get("product_symbol") or "")
        parsed = _parse_option_symbol(symbol)
        underlying = parsed.get("underlying") or ("ETH" if "ETH" in symbol else "BTC")
        cv = DELTA_CONTRACT_VALUE.get(underlying, 1.0)
        entry = float(p.get("entry_price") or 0)
        mark = float(p.get("mark_price") or 0)
        positions.append({
            "symbol": symbol,
            "underlying": underlying,
            "option_type": parsed.get("option_type") or "",
            "strike": parsed.get("strike"),
            "expiry": parsed.get("expiry") or "",
            "side": "BUY" if size > 0 else "SELL",
            "size": abs(size),
            "entry_price": entry,
            "mark_price": mark,
            "pnl_usd": round((mark - entry) * size * cv, 6),
            "margin_usd": float(p.get("margin") or 0),
            "liquidation_price": float(p.get("liquidation_price") or 0) or None,
            "realized_cashflow_usd": float(p.get("realized_cashflow") or 0),
        })
    positions.sort(key=lambda r: (r["underlying"], r["expiry"], r["symbol"]))
    return {
        "status": "success",
        "account": {"id": str(account["_id"]), "name": account.get("name", "")},
        "usd_inr_rate": get_usd_inr_rate(db),
        "positions": positions,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }
