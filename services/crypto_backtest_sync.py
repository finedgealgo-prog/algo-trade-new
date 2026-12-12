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
MANUAL_SYNC_DAYS = 365  # Manual Sync button, when no start date is given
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


async def run_sync(*, trigger: str = "auto", start_date: Optional[str] = None, end_date: Optional[str] = None,
                   source: str = "own", replace: bool = False) -> dict:
    """Run one sync (with one retry). Never raises for AlgoTest/ingest errors —
    returns {"ok": False, "error": ...} and sends the Telegram alert instead."""
    from api.routers import crypto_backtest as cb

    if _run_lock.locked():
        return {"ok": False, "error": "A sync is already running"}
    async with _run_lock:
        settings = await asyncio.to_thread(get_settings, source)
        portfolio_id = settings["portfolio_id"]
        user_id = settings["session_user_id"]
        today = now_ist().strftime("%Y-%m-%d")
        if not start_date:
            # Default window = last 3 days. If the last successful sync is older than that
            # (missed days / server down), start from the last sync date instead.
            start_date = (now_ist() - timedelta(days=LOOKBACK_DAYS)).strftime("%Y-%m-%d")
            last = settings.get("last_sync_date") or cb._iso(await asyncio.to_thread(lambda: cb._last_date(cb._db(), source)))
            if last and last < start_date:
                start_date = last
            elif not last and source == "cryptox":
                start_date = (now_ist() - timedelta(days=FIRST_BACKFILL_DAYS)).strftime("%Y-%m-%d")
        end_date = end_date or today
        if start_date > end_date:
            start_date = end_date

        await asyncio.to_thread(_set_state, source, last_run_at=datetime.now(timezone.utc).isoformat(),
                                last_status="running", last_error="")
        log.info("[crypto backtest sync] %s run portfolio=%s %s → %s", trigger, portfolio_id, start_date, end_date)

        errors: list[str] = []
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                if not user_id:
                    raise SyncError(f"No app user with mobile {NOTIFY_MOBILE} to take the AlgoTest session from")
                payload = await _attempt(user_id, portfolio_id, start_date, end_date)
                by_item = cb.parse_algotest_response(payload)
                filename = f"auto-sync {portfolio_id} {start_date}..{end_date}"
                date_range = (int(start_date.replace("-", "")), int(end_date.replace("-", ""))) if replace else None
                summary = await asyncio.to_thread(cb.ingest, cb._db(), by_item, mode="range" if replace else "append",
                                                  date_range=date_range, filename=filename,
                                                  user={"name": f"AlgoTest auto sync ({trigger})"}, source=source)
                await asyncio.to_thread(_set_state, source, last_status="success", last_error="", last_summary=summary,
                                        last_sync_date=end_date)
                log.info("[crypto backtest sync] ok attempt=%d added=%d", attempt, summary.get("added", 0))
                return {"ok": True, "attempts": attempt, "summary": summary}
            except (algotest_client.AlgoTestError, SyncError, ValueError) as exc:
                errors.append(str(exc))
            except Exception as exc:  # unexpected — still retry / alert, never kill the loop
                log.exception("[crypto backtest sync] attempt %d crashed", attempt)
                errors.append(f"{type(exc).__name__}: {exc}")
            log.warning("[crypto backtest sync] attempt %d/%d failed: %s", attempt, MAX_ATTEMPTS, errors[-1])

        error = errors[-1][:500]
        await asyncio.to_thread(_set_state, source, last_status="failed", last_error=error)
        lines = [
            f"Backtest import FAILED ({ {'own': 'our strategies', 'old': 'old strategies', 'cryptox': 'CryptoX'}[source] })",
            f"Portfolio: {portfolio_id}",
            f"Dates: {start_date} → {end_date}",
            f"Trigger: {trigger}",
            *[f"Attempt {i}: {e[:300]}" for i, e in enumerate(errors, start=1)],
        ]
        await asyncio.to_thread(_notify, lines, f"{portfolio_id}:{end_date}:{datetime.now(timezone.utc).timestamp():.0f}")
        return {"ok": False, "attempts": len(errors), "error": error}


# ── Manual Sync button: every dataset, one after the other ─────────────────────
_manual: dict[str, Any] = {"running": False, "current": None, "start_date": None, "finished_at": None, "results": {}}
_manual_tasks: set = set()


def manual_state() -> dict:
    return {**_manual, "results": dict(_manual["results"])}


async def _run_manual(start_date: str, who: str) -> None:
    try:
        for source in SYNCS:
            _manual["current"] = source
            while _run_lock.locked():  # let a running auto sync finish first
                await asyncio.sleep(POLL_INTERVAL_SECONDS)
            try:
                res = await run_sync(trigger=f"manual by {who}".strip(), start_date=start_date, source=source, replace=True)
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
    start_date = start_date or (now_ist() - timedelta(days=MANUAL_SYNC_DAYS)).strftime("%Y-%m-%d")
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
