"""
algotest_portfolio_export.py
────────────────────────────
Crypto → Strategy → Top performers → "AlgoTest import": the entry times picked there are
saved as AlgoTest strategies and put into an AlgoTest portfolio (an existing one, or a new one).

AlgoTest API (read off algotest.in's own frontend):
  GET  /portfolios                      → [{_id, name, strategies: [ids]}]
  GET  /portfolio/<id>                  → {name, is_weekdays, strategies: [{_id, multiplier, dte, weekdays, checked, …}],
                                           analyst_strategies, creator_strategies, signal_strategies}
  POST /portfolio   {name, is_weekdays, strategies, analyst_strategy_subscriptions,
                     creator_strategy_subscriptions, signal_strategies}            → {_id}   (409 = name taken)
  PUT  /portfolio/<id>  (same body)
  GET  /strategies                      → [{_id, name, …}]
  POST /strategy    {name, strategy, attributes, folder}                           → {_id}
  portfolio `strategies` items: {id, checked, multiplier, dte, weekdays}

A pick is (scan job, entry time, weekday). Its strategy = the scan's definition with that entry
time, run on that weekday only. The AlgoTest strategy id made for a pick is remembered
(collection strategy_scan_algotest_map), so the same pick going into another portfolio re-uses
that strategy instead of creating a new one.
"""

from __future__ import annotations

import copy
from datetime import datetime, timezone
from typing import Any, Optional

from services import algotest_client
from services import strategy_time_scan as scan

MAP = "strategy_scan_algotest_map"
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
# AlgoTest stores every DTE (0…79) on a weekday-run strategy
ALL_DTE = list(range(80))
# the only AlgoTest account the import goes to: the user's own (primary) login
ACCOUNT = "primary"


class ExportError(Exception):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sid(user_id: str, account: str = ACCOUNT) -> str:
    return scan.session_uid(user_id, account)


def _map():
    return scan._db()[MAP]


def parse_pick(pick_id: str) -> tuple[str, str, str]:
    parts = str(pick_id).split("|")
    if len(parts) != 3 or parts[2] not in WEEKDAYS or len(parts[1]) != 5:
        raise ExportError(f"Bad entry time id: {pick_id}")
    return parts[0], parts[1], parts[2]


def entry_hhmm(strategy: dict) -> Optional[str]:
    found = scan._time_params(strategy.get("EntryIndicators"))
    return f"{int(found[0].get('Hour', 0)):02d}:{int(found[0].get('Minute', 0)):02d}" if len(found) == 1 else None


def fit_expiry(strategy: dict) -> dict:
    """Exit 17:29 for an entry before the 17:30 expiry (see strategy_time_scan.fit_expiry)."""
    return scan.fit_expiry(copy.deepcopy(strategy))


def strategy_for(job: dict, hhmm: str) -> tuple[dict, dict]:
    """(AlgoTest definition, attributes) of a scan job at one entry time."""
    body = scan.algotest_payload(job["payload"])
    return scan.fit_expiry(scan._set_entry_time(body["strategy"], hhmm)), body["attributes"]


async def fix_imported_exits(user_id: str) -> dict:
    """Set the exit of every imported strategy on AlgoTest to what an import gives now: the scan's own
    exit, or 17:29 for an entry before 17:30."""
    sid = _sid(user_id)
    alive = await _existing_strategy_ids(user_id)
    fixed, ok_already, gone, failed = [], [], [], []
    for doc in _map().find({"user_id": user_id, "account": ACCOUNT}):
        strategy_id = doc.get("strategy_id")
        if strategy_id not in alive:
            gone.append(doc.get("name"))
            continue
        try:
            job = scan.get_job(user_id, doc["job_id"])
            want, _ = strategy_for(job, doc["time"])
            cur = await algotest_client.request(sid, "GET", f"/strategy/{strategy_id}")
            new = copy.deepcopy(cur["strategy"])
            new["ExitIndicators"] = want["ExitIndicators"]
            if new == cur["strategy"]:
                ok_already.append(cur.get("name"))
                continue
            await algotest_client.request(sid, "PUT", f"/strategy/{strategy_id}",
                                          json_body={"name": cur.get("name"), "strategy": new, "attributes": cur.get("attributes") or {}})
            fixed.append(f"{cur.get('name')} → exit {scan._param_hhmm(scan._time_params(new['ExitIndicators'])[0])}")
        except Exception as exc:  # noqa: BLE001
            failed.append(f"{doc.get('name')}: {exc}")
    return {"fixed": fixed, "unchanged": ok_already, "missing_on_algotest": gone, "failed": failed}


def weekdays_only(day: str) -> dict:
    return {d: d == day for d in WEEKDAYS}


async def list_portfolios(user_id: str, account: str = ACCOUNT) -> list[dict]:
    rows = await algotest_client.request(_sid(user_id, account), "GET", "/portfolios")
    out = [{"_id": r.get("_id"), "name": r.get("name") or "", "count": len(r.get("strategies") or [])} for r in rows or [] if r.get("_id")]
    return sorted(out, key=lambda r: r["name"].lower())


async def _existing_strategy_ids(user_id: str, account: str = ACCOUNT) -> set[str]:
    rows = await algotest_client.request(_sid(user_id, account), "GET", "/strategies", timeout=60.0)
    if isinstance(rows, dict):
        rows = rows.get("strategies") or rows.get("data") or []
    return {str(r.get("_id")) for r in rows or [] if isinstance(r, dict) and r.get("_id")}


def _unique_name(name: str) -> str:
    """Spaces → "-", then a random 5-char [a-z0-9] suffix: "My Strat 00:30" → "My-Strat-00:30-k3x9a"."""
    import random, re, string
    base = re.sub(r"\s+", "-", (name or "").strip()).strip("-") or "strategy"
    tail = "".join(random.choices(string.ascii_lowercase + string.digits, k=5))
    return f"{base[:114]}-{tail}"


async def _copy_backtest_strategy(user_id: str, account: str, pick_id: str, alive: set[str], custom_name: str) -> tuple[str, bool]:
    """pick_id "bt|<dataset>|<AlgoTest strategy id>" (Strategy Backtest tabs): the strategy is already on the dataset's AlgoTest
    account; on any other account a copy of its definition is made (once, then remembered)."""
    from services import crypto_backtest_sync

    _, source, item_id = pick_id.split("|")[:3]
    if item_id in alive:
        return item_id, False  # this account already has the strategy itself
    src_user = crypto_backtest_sync.get_settings(source)["session_user_id"]
    saved = await algotest_client.request(src_user, "GET", f"/strategy/{item_id}", timeout=40)
    if not isinstance(saved, dict) or not isinstance(saved.get("strategy"), dict):
        raise ExportError(f"AlgoTest returned no strategy {item_id}")
    name = _unique_name(custom_name.strip() or saved.get("name") or item_id)
    res = await algotest_client.request(_sid(user_id, account), "POST", "/strategy",
                                        json_body={"name": name, "strategy": saved["strategy"], "attributes": saved.get("attributes") or {}, "folder": None})
    strategy_id = str((res or {}).get("_id") or "")
    if not strategy_id:
        raise ExportError(f"AlgoTest did not return a strategy id for {name}")
    _map().update_one({"user_id": user_id, "account": account, "pick_id": pick_id},
                      {"$set": {"strategy_id": strategy_id, "name": name, "updated_at": _now()}, "$setOnInsert": {"created_at": _now(), "portfolios": []}}, upsert=True)
    alive.add(strategy_id)
    return strategy_id, True


async def ensure_strategy(user_id: str, pick_id: str, alive: set[str], custom_name: str = "", account: str = ACCOUNT) -> tuple[str, bool]:
    """AlgoTest strategy id of a pick: the remembered one if it still exists, else a new one."""
    known = _map().find_one({"user_id": user_id, "account": account, "pick_id": pick_id})
    if known and known.get("strategy_id") in alive:
        return known["strategy_id"], False
    if pick_id.startswith("bt|"):
        return await _copy_backtest_strategy(user_id, account, pick_id, alive, custom_name)
    job_id, hhmm, day = parse_pick(pick_id)
    try:
        job = scan.get_job(user_id, job_id)
    except scan.ScanError as exc:
        raise ExportError(f"Backtest of {pick_id} not found: {exc}") from exc
    definition, attributes = strategy_for(job, hhmm)
    name = _unique_name(custom_name.strip() or f"{job.get('name') or 'scan'} {hhmm} {day[:3].capitalize()}")
    res = await algotest_client.request(_sid(user_id, account), "POST", "/strategy",
                                        json_body={"name": name, "strategy": definition, "attributes": attributes, "folder": None})
    strategy_id = str((res or {}).get("_id") or "")
    if not strategy_id:
        raise ExportError(f"AlgoTest did not return a strategy id for {name}")
    _map().update_one(
        {"user_id": user_id, "account": account, "pick_id": pick_id},
        {"$set": {"strategy_id": strategy_id, "name": name, "job_id": job_id, "time": hhmm, "day": day, "updated_at": _now()},
         "$setOnInsert": {"created_at": _now(), "portfolios": []}},
        upsert=True,
    )
    alive.add(strategy_id)
    return strategy_id, True


def _portfolio_item(s: dict) -> dict:
    return {"id": s.get("_id"), "checked": s.get("checked", True), "multiplier": s.get("multiplier", 1),
            "dte": s.get("dte") or ALL_DTE, "weekdays": s.get("weekdays") or {d: True for d in WEEKDAYS}}


async def import_picks(user_id: str, items: list[dict], portfolio_id: Optional[str] = None, new_name: Optional[str] = None, account: str = ACCOUNT) -> dict:
    """items: [{pick_id, multiplier}] → strategies created / re-used, then mapped into the portfolio."""
    if not items:
        raise ExportError("Nothing to import: tick at least one strategy")
    if not portfolio_id and not (new_name or "").strip():
        raise ExportError("Choose a portfolio or enter a new portfolio name")
    alive = await _existing_strategy_ids(user_id, account)
    rows: list[dict] = []
    created = reused = 0
    for it in items:
        pick_id = str(it.get("pick_id") or "")
        strategy_id, is_new = await ensure_strategy(user_id, pick_id, alive, str(it.get("name") or ""), account)
        created += is_new
        reused += not is_new
        if pick_id.startswith("bt|"):  # a Strategy Backtest row: its own run days
            days = {d: bool((it.get("weekdays") or {}).get(d, True)) for d in WEEKDAYS}
        else:
            _, _, day = parse_pick(pick_id)
            days = weekdays_only(day)
        mult = float(it.get("multiplier") or 1)
        rows.append({"id": strategy_id, "checked": True, "multiplier": int(mult) if mult.is_integer() else mult,
                     "dte": ALL_DTE, "weekdays": days, "pick_id": pick_id})

    sid = _sid(user_id, account)
    ours = [{k: v for k, v in r.items() if k != "pick_id"} for r in rows]
    if portfolio_id:
        cur = await algotest_client.request(sid, "GET", f"/portfolio/{portfolio_id}")
        mine = {r["id"] for r in ours}
        kept = [_portfolio_item(s) for s in cur.get("strategies") or [] if s.get("_id") not in mine]
        body = {
            "name": cur.get("name"),
            "is_weekdays": True,
            "strategies": kept + ours,
            "analyst_strategy_subscriptions": [
                {"id": s.get("bookmark_id") or s.get("_id"), "dte": s.get("dte"), "weekdays": s.get("weekdays"),
                 "multiplier": s.get("multiplier", 1), "checked": s.get("checked", True)}
                for s in cur.get("analyst_strategies") or []
            ],
            "creator_strategy_subscriptions": [_portfolio_item(s) for s in cur.get("creator_strategies") or []],
            "signal_strategies": cur.get("signal_strategies") or [],
        }
        await algotest_client.request(sid, "PUT", f"/portfolio/{portfolio_id}", json_body=body)
        name = cur.get("name") or ""
    else:
        name = new_name.strip()[:120]
        body = {"name": name, "is_weekdays": True, "strategies": ours,
                "analyst_strategy_subscriptions": [], "creator_strategy_subscriptions": [], "signal_strategies": []}
        try:
            res = await algotest_client.request(sid, "POST", "/portfolio", json_body=body)
        except algotest_client.AlgoTestError as exc:
            if "409" in str(exc):
                raise ExportError(f'A portfolio named "{name}" already exists on AlgoTest: pick it from the list instead') from exc
            raise
        portfolio_id = str((res or {}).get("_id") or "")
        if not portfolio_id:
            raise ExportError("AlgoTest did not return the new portfolio's id")

    for r in rows:
        _map().update_one({"user_id": user_id, "account": account, "pick_id": r["pick_id"]},
                          {"$addToSet": {"portfolios": {"id": portfolio_id, "name": name}}, "$set": {"updated_at": _now()}})
    return {"portfolio_id": portfolio_id, "portfolio_name": name, "created": created, "reused": reused, "count": len(rows)}


def mapped(user_id: str, account: str = ACCOUNT) -> dict[str, Any]:
    """pick_id → {strategy_id, portfolios} for the picks already sent to AlgoTest."""
    return {d["pick_id"]: {"strategy_id": d.get("strategy_id"), "portfolios": d.get("portfolios") or []}
            for d in _map().find({"user_id": user_id, "account": account})}
