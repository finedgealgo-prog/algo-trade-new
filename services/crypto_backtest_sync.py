"""
services/crypto_backtest_sync.py
────────────────────────────────
Automatic daily import of the AlgoTest crypto portfolio backtest — replaces the
manual "download JSON → Crypto → Backtest Upload" step (routers/crypto_backtest.py).

One run:
  1. POST api.algotest.in/backtest_portfolio
        {source:"WEB", portfolio:<id>, weekly_old_regime:true, start_date, end_date}
     start_date = last_sync_date if it is older than (today - 3 days), else today - 3 days
                  (last_sync_date = end_date of the last successful sync; falls back to the
                  last stored trade date before the first sync)
     end_date   = today (IST)
  Runs every day at 22:00 IST (run_at, editable).
  2. poll GET api.algotest.in/backtest_portfolio/<id> → {status, progress, results}
     until status == "completed"
  3. parse + ingest(mode="append") — same idempotent merge as a manual upload

A failed run is retried exactly once (one more POST + poll). If that also fails,
the error goes to Telegram (mobile 7667662644, same channel as the AlgoTest risk alerts).

Settings live in Mongo crypto_backtest_config {_id:"algotest_sync"} so the portfolio id
can be changed from the Backtest Upload page without a deploy:
  {portfolio_id, enabled, run_at:"HH:MM" IST, session_user_id,
   last_run_date, last_run_at, last_status, last_error, last_summary, last_sync_date}
The same job runs for the old strategy set (source="old", settings doc algotest_sync_old)
and the CryptoX portfolio (source="cryptox", settings doc algotest_sync_cryptox).
For CryptoX, with nothing stored yet, it runs at once and pulls one year.

The AlgoTest session used is session_user_id's (services/algotest_client.py), which
re-logs in on its own with the stored phone/password.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, time as dtime, timedelta, timezone
from typing import Any, Optional

from services import algotest_client
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
# source → (settings doc id, default AlgoTest portfolio id)
SYNCS = {
    "own": ("algotest_sync", "6b16c90acdf33f590911d2ef"),  # BTC-NEW-ALL-LIST
    "old": ("algotest_sync_old", "6b02d87fb4ea17f85053b8ca"),  # the previous FinEdge set
    "cryptox": ("algotest_sync_cryptox", "6ac885275ef3a36ba38af2f2"),
}
FIRST_BACKFILL_DAYS = 365  # CryptoX, when nothing is stored yet
BACKFILL_START = "2025-01-01"  # our strategies keep history from here (two years); older days are never asked for
BACKTEST_CHUNK_DAYS = 180      # one AlgoTest backtest run covers at most this many days
GAP_JOIN_DAYS = 7              # missing days closer together than this are fetched in one run
MAX_NO_TRADE_DATES = 800       # days a run found no trades on (kept so they are not asked for again and again)
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
DEFAULT_RUN_AT = "22:00"
NOTIFY_MOBILE = "7667662644"

POLL_INTERVAL_SECONDS = 5
POLL_TIMEOUT_SECONDS = 20 * 60
MAX_ATTEMPTS = 2  # first try + one retry
LOOKBACK_DAYS = 3  # start_date = today - 3 days
LOOP_POLL_SECONDS = 60
_FAILED_STATUSES = {"failed", "error", "errored", "cancelled", "canceled"}

_run_lock = asyncio.Lock()
_first_fill_tried: set[str] = set()  # the empty-dataset import is tried once per server start


class SyncError(Exception):
    pass


def _coll():
    from api.routers.crypto_backtest import CONFIG
    return get_mongo().raw[CONFIG]


def now_ist() -> datetime:
    return datetime.now(IST)


def _default_session_user_id() -> str:
    user = get_mongo().raw["user_details"].find_one({"mobile": NOTIFY_MOBILE}, {"_id": 1})
    return str(user["_id"]) if user else ""


def get_settings(source: str = "own") -> dict:
    sync_id, default_portfolio = SYNCS[source]
    doc = _coll().find_one({"_id": sync_id}) or {}
    out = {
        "portfolio_id": default_portfolio,
        "enabled": True,
        "run_at": DEFAULT_RUN_AT,
        "session_user_id": "",
        "last_run_date": None,
        "last_run_at": None,
        "last_status": None,
        "last_error": "",
        "last_summary": None,
        "last_sync_date": None,
        "running": False,
        **{k: v for k, v in doc.items() if k != "_id"},
    }
    if not out["session_user_id"]:
        out["session_user_id"] = _default_session_user_id()
    out["running"] = _run_lock.locked()
    return out


def save_settings(*, portfolio_id: str, enabled: bool, run_at: str, source: str = "own") -> dict:
    portfolio_id = (portfolio_id or "").strip()
    if not portfolio_id:
        raise ValueError("portfolio_id is required")
    try:
        datetime.strptime(run_at, "%H:%M")
    except ValueError:
        raise ValueError("run_at must be HH:MM (IST)")
    _coll().update_one(
        {"_id": SYNCS[source][0]},
        {"$set": {"portfolio_id": portfolio_id, "enabled": bool(enabled), "run_at": run_at}},
        upsert=True,
    )
    return get_settings(source)


def _set_state(source: str, /, **fields: Any) -> None:
    _coll().update_one({"_id": SYNCS[source][0]}, {"$set": fields}, upsert=True)


def _notify(lines: list[str], ref: str) -> None:
    try:
        from features.telegram_notifier import notify_user_for  # type: ignore
        user_doc = get_mongo().raw["user_details"].find_one({"mobile": NOTIFY_MOBILE})
        message = "\n".join([f"[Algo Trade 2.0 · Crypto Backtest] {lines[0]}", *lines[1:]])
        sent, _ = notify_user_for(user_doc or NOTIFY_MOBILE, "CRYPTO_BACKTEST_SYNC_FAILED", message,
                                  context={"trade_id": ref}, category="algo")
        if not sent:
            log.warning("[crypto backtest sync] telegram not sent (notifications off / no chat)")
    except Exception:
        log.exception("[crypto backtest sync] telegram notify failed")


async def _attempt(user_id: str, portfolio_id: str, start_date: str, end_date: str) -> dict:
    """One POST + poll. Returns the completed AlgoTest response; raises on any failure."""
    body = {
        "source": "WEB",
        "portfolio": portfolio_id,
        "weekly_old_regime": True,
        "start_date": start_date,
        "end_date": end_date,
    }
    started = await algotest_client.request(user_id, "POST", "/backtest_portfolio", json_body=body, timeout=60)
    # POST → {"backtest_ids": [...]} — one per strategy; the completed GET's result
    # items carry the same ids as `_id`, so an older finished run is never mistaken for this one.
    expected_ids = {str(i) for i in (started or {}).get("backtest_ids") or []} if isinstance(started, dict) else set()

    loop = asyncio.get_running_loop()
    deadline = loop.time() + POLL_TIMEOUT_SECONDS
    last_progress: Any = None
    while True:
        await asyncio.sleep(POLL_INTERVAL_SECONDS)
        # a year of results is large, so allow it longer than the default
        payload = await algotest_client.request(user_id, "GET", f"/backtest_portfolio/{portfolio_id}", timeout=120)
        if not isinstance(payload, dict):
            raise SyncError(f"Unexpected progress response: {str(payload)[:200]}")
        status = str(payload.get("status") or "").lower()
        last_progress = payload.get("progress")
        if status == "completed" and expected_ids:
            got_ids = {str(i.get("_id")) for i in payload.get("results") or [] if isinstance(i, dict)}
            if not (expected_ids & got_ids):
                if loop.time() > deadline:
                    raise SyncError("AlgoTest kept returning an older backtest result")
                continue
        if status == "completed":
            failed = [i for i in payload.get("results") or [] if isinstance(i, dict)
                      and str(i.get("status") or "").lower() in _FAILED_STATUSES]
            if failed:
                ids = ", ".join(str(i.get("item_id")) for i in failed[:5])
                raise SyncError(f"{len(failed)} strateg{'y' if len(failed) == 1 else 'ies'} failed on AlgoTest: {ids}")
            return payload
        if status in _FAILED_STATUSES:
            msg = payload.get("message") or payload.get("msg") or payload.get("error") or status
            raise SyncError(f"AlgoTest backtest {status}: {str(msg)[:200]}")
        if loop.time() > deadline:
            raise SyncError(f"Timed out after {POLL_TIMEOUT_SECONDS // 60} min (status={status or '?'}, progress={last_progress})")


# ── 1. strategy list: follow the AlgoTest portfolio ────────────────────────────
def _wanted_items(strategies: list) -> list[dict]:
    items = []
    for st in strategies:
        if not isinstance(st, dict) or not st.get("_id"):
            continue
        wd = st.get("weekdays") if isinstance(st.get("weekdays"), dict) else {}
        items.append({
            "item_id": str(st["_id"]),
            "name": str(st.get("name") or st["_id"]),
            "ticker": str(st.get("underlying") or ""),
            "checked": bool(st.get("checked", True)),
            "multiplier": st.get("multiplier", 1),
            "weekdays": {d: bool(wd.get(d, True)) for d in WEEKDAYS},
        })
    return items


async def sync_strategy_list(source: str, portfolio_id: str, user_id: str) -> dict:
    """Read the portfolio's strategies from AlgoTest (GET /portfolio/<id>) and make our strategy list match:
    new strategies are added, changed ones (name / on-off / multiplier / weekdays) updated, strategies that are
    no longer in the portfolio removed together with their stored trades. A reply with no strategies, or one that
    would remove more than half of them, is treated as a bad reply and changes nothing.
    Returns {added:[...], removed:[...], changed:[...], name, skipped: reason|""}."""
    from api.routers import crypto_backtest as cb

    data = await algotest_client.request(user_id, "GET", f"/portfolio/{portfolio_id}", timeout=40)
    strategies = data.get("strategies") if isinstance(data, dict) else None
    wanted = _wanted_items(strategies or [])
    out: dict[str, Any] = {"added": [], "removed": [], "changed": [], "name": "", "skipped": ""}
    if not wanted:
        out["skipped"] = "AlgoTest returned no strategies — list left as it is"
        return out

    def _apply() -> None:
        db = cb._db()
        trades_coll, config_id, _ = cb.SOURCES[source]
        cfg = db[cb.CONFIG].find_one({"_id": config_id}) or {"_id": config_id, "name": "", "usd_inr_rate": 85, "items": []}
        have = {str(i.get("item_id")): i for i in cfg.get("items", [])}
        want = {i["item_id"]: i for i in wanted}
        added = [i for i in want if i not in have]
        removed = [i for i in have if i not in want]
        changed = [i for i in want if i in have and any(have[i].get(k) != want[i][k] for k in want[i])]
        if removed and have and len(removed) > len(have) / 2:
            out["skipped"] = f"would remove {len(removed)} of {len(have)} strategies — treated as a bad reply, list left as it is"
            return
        name = str((data or {}).get("name") or cfg.get("name") or "")
        if added or removed or changed or name != cfg.get("name"):
            cfg["items"] = wanted                    # portfolio order, portfolio values
            cfg["name"] = name
            db[cb.CONFIG].replace_one({"_id": config_id}, cfg, upsert=True)
        if removed:
            db[trades_coll].delete_many({"item_id": {"$in": removed}})
        out.update(added=added, removed=removed, changed=changed, name=name)

    await asyncio.to_thread(_apply)
    return out


# ── 2. which days still need a backtest ────────────────────────────────────────
def _plan_ranges(source: str, strategy_list: dict, today: str, no_trade: set[str]) -> list[tuple[str, str]]:
    """Date windows to backtest, as [(start, end)] ISO strings.
    • a new strategy, or nothing stored yet  → the whole history (BACKFILL_START → today) in one go;
    • otherwise: every day since BACKFILL_START that should have trades (a strategy is on that weekday) but has none
      stored — plus the last LOOKBACK_DAYS days, which are always re-read because today's trades keep arriving."""
    from api.routers import crypto_backtest as cb

    db = cb._db()
    trades_coll, config_id, _ = cb.SOURCES[source]
    have = {int(d) for d in db[trades_coll].distinct("entry_date")}
    cfg = db[cb.CONFIG].find_one({"_id": config_id}) or {}
    on = set()
    for i in cfg.get("items", []):
        if i.get("checked", True):
            on |= {d for d in WEEKDAYS if (i.get("weekdays") or {}).get(d, True)}
    floor = BACKFILL_START if source == "own" else (cb._iso(min(have)) if have else (now_ist() - timedelta(days=FIRST_BACKFILL_DAYS)).strftime("%Y-%m-%d"))
    end = datetime.strptime(today, "%Y-%m-%d").date()
    day = datetime.strptime(floor, "%Y-%m-%d").date()
    if strategy_list.get("added") or not have:
        return _chunk([(floor, today)])
    tail_from = end - timedelta(days=LOOKBACK_DAYS)
    missing = []
    while day <= end:
        iso = day.strftime("%Y-%m-%d")
        if day >= tail_from or (WEEKDAYS[day.weekday()] in on and int(iso.replace("-", "")) not in have and iso not in no_trade):
            missing.append(day)
        day += timedelta(days=1)
    ranges: list[tuple[Any, Any]] = []
    for d in missing:
        if ranges and (d - ranges[-1][1]).days <= GAP_JOIN_DAYS:
            ranges[-1] = (ranges[-1][0], d)
        else:
            ranges.append((d, d))
    return _chunk([(a.strftime("%Y-%m-%d"), b.strftime("%Y-%m-%d")) for a, b in ranges])


def _chunk(ranges: list[tuple[str, str]]) -> list[tuple[str, str]]:
    out = []
    for a, b in ranges:
        start, end = datetime.strptime(a, "%Y-%m-%d").date(), datetime.strptime(b, "%Y-%m-%d").date()
        while start <= end:
            stop = min(end, start + timedelta(days=BACKTEST_CHUNK_DAYS - 1))
            out.append((start.strftime("%Y-%m-%d"), stop.strftime("%Y-%m-%d")))
            start = stop + timedelta(days=1)
    return out


def _remember_no_trade_days(source: str, start: str, end: str, today: str, known: set[str]) -> set[str]:
    """After a window was backtested: days in it that are still empty (and are not today / yesterday, which may still
    be filling) had no trades — remember them so the next run does not ask again."""
    from api.routers import crypto_backtest as cb

    db = cb._db()
    trades_coll, config_id, _ = cb.SOURCES[source]
    have = {int(d) for d in db[trades_coll].distinct("entry_date", {"entry_date": {"$gte": int(start.replace("-", "")), "$lte": int(end.replace("-", ""))}})}
    cutoff = (datetime.strptime(today, "%Y-%m-%d").date() - timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%d")
    day, last = datetime.strptime(start, "%Y-%m-%d").date(), datetime.strptime(end, "%Y-%m-%d").date()
    while day <= last:
        iso = day.strftime("%Y-%m-%d")
        if iso < cutoff and int(iso.replace("-", "")) not in have:
            known.add(iso)
        day += timedelta(days=1)
    return known


async def run_sync(*, trigger: str = "auto", start_date: Optional[str] = None, end_date: Optional[str] = None,
                   source: str = "own", replace: bool = False, refresh_from: Optional[str] = None) -> dict:
    """One sync. Every run first makes the strategy list match the AlgoTest portfolio, then backtests:
      • automatic AND the Manual Sync button (no dates): only the days that still need data — see _plan_ranges;
      • refresh_from (Manual Sync with a "re-read from" date): that window is also re-backtested and the stored trades
        in it are replaced — the way to pick up a strategy you edited on AlgoTest;
      • start_date/end_date (single-source sync/run endpoint): exactly that window (replace=True overwrites it).
    Each window is tried twice. Never raises for AlgoTest/ingest errors: returns {"ok": False, "error": ...} and
    sends the Telegram alert instead."""
    from api.routers import crypto_backtest as cb

    if _run_lock.locked():
        return {"ok": False, "error": "A sync is already running"}
    async with _run_lock:
        settings = await asyncio.to_thread(get_settings, source)
        portfolio_id = settings["portfolio_id"]
        user_id = settings["session_user_id"]
        today = now_ist().strftime("%Y-%m-%d")
        end_date = end_date or today
        await asyncio.to_thread(_set_state, source, last_run_at=datetime.now(timezone.utc).isoformat(),
                                last_status="running", last_error="")

        errors: list[str] = []
        try:
            if not user_id:
                raise SyncError(f"No app user with mobile {NOTIFY_MOBILE} to take the AlgoTest session from")
            # 1. strategy list (a failure here is reported but does not stop the backtest import)
            strategy_list: dict[str, Any] = {"added": [], "removed": [], "changed": [], "skipped": ""}
            try:
                strategy_list = await sync_strategy_list(source, portfolio_id, user_id)
                if strategy_list.get("added") or strategy_list.get("removed") or strategy_list.get("changed"):
                    log.info("[crypto backtest sync] %s strategies: +%d -%d ~%d", source, len(strategy_list["added"]),
                             len(strategy_list["removed"]), len(strategy_list["changed"]))
            except Exception as exc:
                log.warning("[crypto backtest sync] %s strategy list not updated: %s", source, exc)
                strategy_list["skipped"] = f"strategy list not updated: {str(exc)[:160]}"
            # 2. which windows
            no_trade = set(settings.get("no_trade_dates") or [])
            if start_date:
                windows = [(start_date if start_date <= end_date else end_date, end_date, replace)]
            else:
                planned = await asyncio.to_thread(_plan_ranges, source, strategy_list, today, no_trade)
                refresh = _chunk([(min(refresh_from, end_date), end_date)]) if refresh_from else []
                # a planned window that starts inside the refreshed span is already covered by it
                windows = [(a, b, True) for a, b in refresh] + [(a, b, False) for a, b in planned if not refresh_from or b < refresh_from]
            log.info("[crypto backtest sync] %s %s portfolio=%s windows=%s", trigger, source, portfolio_id, windows)
        except (algotest_client.AlgoTestError, SyncError, ValueError) as exc:
            windows, strategy_list, no_trade = [], {}, set()
            errors.append(str(exc))

        runs: list[dict] = []
        added_total = 0
        for start, end, win_replace in windows if not errors else []:
            last_error = ""
            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    payload = await _attempt(user_id, portfolio_id, start, end)
                    by_item = cb.parse_algotest_response(payload)
                    use_replace = win_replace
                    summary = await asyncio.to_thread(
                        cb.ingest, cb._db(), by_item, mode="range" if use_replace else "append",
                        date_range=(int(start.replace("-", "")), int(end.replace("-", ""))) if use_replace else None,
                        filename=f"auto-sync {portfolio_id} {start}..{end}", user={"name": f"AlgoTest auto sync ({trigger})"}, source=source)
                    added_total += int(summary.get("added", 0))
                    runs.append({"from": start, "to": end, "added": summary.get("added", 0)})
                    no_trade = await asyncio.to_thread(_remember_no_trade_days, source, start, end, today, no_trade)
                    last_error = ""
                    log.info("[crypto backtest sync] %s %s..%s ok added=%d", source, start, end, summary.get("added", 0))
                    break
                except (algotest_client.AlgoTestError, SyncError, ValueError) as exc:
                    last_error = str(exc)
                except Exception as exc:  # unexpected — still retry / alert, never kill the loop
                    log.exception("[crypto backtest sync] %s %s..%s crashed", source, start, end)
                    last_error = f"{type(exc).__name__}: {exc}"
                log.warning("[crypto backtest sync] %s %s..%s attempt %d/%d failed: %s", source, start, end, attempt, MAX_ATTEMPTS, last_error)
            if last_error:
                errors.append(f"{start}..{end}: {last_error}")
                break  # later windows would fail the same way; the next run picks them up again

        if not errors:
            last_summary = {"added": added_total, "runs": runs, "strategies": {k: strategy_list.get(k, []) for k in ("added", "removed", "changed")},
                            "strategy_list_note": strategy_list.get("skipped", ""), "windows": len(windows)}
            await asyncio.to_thread(_set_state, source, last_status="success", last_error="", last_summary=last_summary,
                                    last_sync_date=end_date, no_trade_dates=sorted(no_trade)[-MAX_NO_TRADE_DATES:])
            return {"ok": True, "attempts": 1, "summary": last_summary}

        error = errors[-1][:500]
        await asyncio.to_thread(_set_state, source, last_status="failed", last_error=error)
        lines = [
            f"Backtest import FAILED ({ {'own': 'our strategies', 'old': 'old strategies', 'cryptox': 'CryptoX'}[source] })",
            f"Portfolio: {portfolio_id}",
            f"Dates: {windows[0][0] if windows else start_date or '-'} → {end_date}",
            f"Trigger: {trigger}",
            *[f"Error {i}: {e[:300]}" for i, e in enumerate(errors, start=1)],
        ]
        await asyncio.to_thread(_notify, lines, f"{portfolio_id}:{end_date}:{datetime.now(timezone.utc).timestamp():.0f}")
        return {"ok": False, "attempts": len(errors), "error": error}


# ── Manual Sync button: every dataset, one after the other ─────────────────────
_manual: dict[str, Any] = {"running": False, "current": None, "start_date": None, "finished_at": None, "results": {}}
_manual_tasks: set = set()


def manual_state() -> dict:
    return {**_manual, "results": dict(_manual["results"])}


async def _run_manual(start_date: Optional[str], who: str) -> None:
    try:
        for source in SYNCS:
            _manual["current"] = source
            while _run_lock.locked():  # let a running auto sync finish first
                await asyncio.sleep(POLL_INTERVAL_SECONDS)
            try:
                # same steps as the daily sync (strategy list, then only the days that need data); a chosen date also re-reads that span
                res = await run_sync(trigger=f"manual by {who}".strip(), source=source, refresh_from=start_date)
            except Exception as exc:  # noqa: BLE001 — the other datasets must still run
                log.exception("[crypto backtest sync] manual %s crashed", source)
                res = {"ok": False, "error": str(exc)}
            _manual["results"][source] = {"ok": res["ok"], "error": res.get("error", "")}
    finally:
        _manual.update(running=False, current=None, finished_at=datetime.now(timezone.utc).isoformat())


def start_manual_sync(start_date: Optional[str], who: str) -> bool:
    """Start in the background; False if one is already running."""
    if _manual["running"]:
        return False
    _manual.update(running=True, current="own", start_date=start_date, finished_at=None, results={})
    task = asyncio.create_task(_run_manual(start_date, who))
    _manual_tasks.add(task)
    task.add_done_callback(_manual_tasks.discard)
    return True


def _claim(source: str, day: str) -> bool:
    """Exactly-once per IST day, even across restarts."""
    sync_id = SYNCS[source][0]
    res = _coll().update_one(
        {"_id": sync_id, "last_run_date": {"$ne": day}},
        {"$set": {"last_run_date": day}},
    )
    if res.matched_count:
        return True
    # first ever run: the settings doc may not exist yet
    if not _coll().find_one({"_id": sync_id}):
        _coll().update_one({"_id": sync_id}, {"$setOnInsert": {"last_run_date": day}}, upsert=True)
        return True
    return False


def _is_empty(source: str) -> bool:
    from api.routers import crypto_backtest as cb
    return cb._last_date(cb._db(), source) is None


async def sync_loop() -> None:
    """Daily at run_at (IST). Polls, so a restart after run_at still runs that day."""
    while True:
        await asyncio.sleep(LOOP_POLL_SECONDS)
        for source in SYNCS:
            try:
                settings = await asyncio.to_thread(get_settings, source)
                if not settings.get("enabled"):
                    continue
                now = now_ist()
                hh, mm = (int(x) for x in str(settings.get("run_at") or DEFAULT_RUN_AT).split(":"))
                # a CryptoX tab with no data yet doesn't wait for run_at
                first_fill = source == "cryptox" and await asyncio.to_thread(_is_empty, source)
                if now.time() < dtime(hh, mm):
                    # first import ahead of run_at: doesn't claim the day, so tonight's run still happens
                    if first_fill and source not in _first_fill_tried:
                        _first_fill_tried.add(source)
                        await run_sync(trigger="first import", source=source)
                    continue
                day = now.strftime("%Y-%m-%d")
                if settings.get("last_run_date") == day:
                    continue
                if not await asyncio.to_thread(_claim, source, day):
                    continue
                await run_sync(trigger="auto", source=source)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("[crypto backtest sync] %s loop cycle failed", source)
