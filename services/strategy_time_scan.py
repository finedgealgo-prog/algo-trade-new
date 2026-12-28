"""
services/strategy_time_scan.py
──────────────────────────────
Entry-time scan on AlgoTest: take ONE strategy definition and backtest it once per
entry time (e.g. 21:00, 21:05 … 08:00 next day). Only the entry time changes.

AlgoTest contract (from their own frontend bundle):
  POST /backtest  {name, start_date, end_date, strategy, attributes, source:"WEB"} → {backtest_id}
  GET  /backtest_status/<id>  → {status: running | completed | failed}
  GET  /backtest/<id>         → result

Protecting the AlgoTest account (their limits are not published, so be conservative):
  • one job at a time in this process; times go in small batches (default 3, max 10),
    their POSTs spaced a few seconds apart, and the next batch waits for the whole batch
  • a gap (+ random jitter) between batches, slow status polling
  • at most `per_minute` backtests are submitted in any 60 seconds (default 2)
  • a 429 "Try again in N seconds" is not a failure: every request waits N+5 s, the rate is
    lowered to what AlgoTest just allowed, and the same time is sent again (the refused POST
    started nothing, so nothing is duplicated)
  • 401 / 403 / other "limit"-like answers pause the job at once
  • MAX_CONSECUTIVE_FAILURES in a row pauses the job
  • no daily cap (user's choice); the number sent per day is only counted and shown
  • a time already completed with the identical definition + dates is reused, not re-sent

Collections: strategy_scan_jobs, strategy_scan_results {key, job_ids…}, strategy_scan_usage
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import random
import re
from collections import deque
import secrets
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from bson import ObjectId

from services import algotest_client
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

IST = timezone(timedelta(hours=5, minutes=30))
JOBS = "strategy_scan_jobs"
RESULTS = "strategy_scan_results"
USAGE = "strategy_scan_usage"

MIN_GAP_SECONDS = 10
DEFAULT_GAP_SECONDS = 20
DEFAULT_BATCH = 3
DEFAULT_PER_MINUTE = 2  # AlgoTest answers 429 "Backtest rate limit exceeded… 60 seconds"; stay well under it
MAX_RATE_RETRIES = 6
MAX_BATCH = 10
STAGGER_SECONDS = 3  # between the POSTs inside one batch
MAX_SLOTS = 300
POLL_SECONDS = 5
RUN_TIMEOUT_SECONDS = 6 * 60
MAX_CONSECUTIVE_FAILURES = 3
_LIMIT_WORDS = ("-> 401", "-> 403", "limit", "too many", "credit", "quota", "blocked", "subscri",
                "login", "logged into")

# One scan at a time PER AlgoTest account (each account has its own rate limit):
# session id -> (task, job id)
_tasks: dict[str, tuple[asyncio.Task, str]] = {}



def session_uid(user_id: str, account: Optional[str]) -> str:
    """Key of the stored AlgoTest login (algotest_session): the user's own for the primary account."""
    return user_id if account in (None, "", "primary") else f"{user_id}:acct:{account}"


def running_job(user_id: str, account: Optional[str]) -> str:
    """Id of the scan currently running on this account, '' when it is free."""
    entry = _tasks.get(session_uid(user_id, account))
    return entry[1] if entry and not entry[0].done() else ""


class ScanError(Exception):
    pass


class RateLimited(Exception):
    def __init__(self, seconds: float, text: str) -> None:
        super().__init__(text)
        self.seconds = seconds


def _retry_after(text: str) -> float:
    m = re.search(r"(\d+)\s*second", text)
    return float(m.group(1)) if m else 60.0


class _Pace:
    """Allows `per_minute` submissions per rolling 60 s and honours AlgoTest's cool-down."""

    def __init__(self, per_minute: int) -> None:
        self.per_minute = max(1, per_minute)
        self.sent: deque[float] = deque()
        self.cooldown_until = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            while True:
                now = time.monotonic()
                while self.sent and now - self.sent[0] >= 60:
                    self.sent.popleft()
                wait = self.cooldown_until - now
                if wait <= 0 and len(self.sent) >= self.per_minute:
                    wait = 60 - (now - self.sent[0]) + 0.5
                if wait <= 0:
                    break
                await asyncio.sleep(wait)
            self.sent.append(time.monotonic())

    def refused(self, seconds: float) -> int:
        """AlgoTest said no: cool down for everyone and learn a lower rate."""
        now = time.monotonic()
        self.cooldown_until = max(self.cooldown_until, now + seconds + 5)
        recent = sum(1 for t in self.sent if now - t < 60)
        self.per_minute = max(1, min(self.per_minute, recent - 2))
        return self.per_minute


def _db():
    return get_mongo().raw


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def time_slots(start: str, end: str, step: int) -> list[str]:
    """Inclusive HH:MM list; end earlier than start means next day."""
    try:
        a, b = (datetime.strptime(v, "%H:%M") for v in (start, end))
    except ValueError:
        raise ScanError("Window times must be HH:MM")
    if step < 1:
        raise ScanError("Interval must be at least 1 minute")
    first = a.hour * 60 + a.minute
    last = b.hour * 60 + b.minute
    if last < first:
        last += 24 * 60
    return [f"{(m // 60) % 24:02d}:{m % 60:02d}" for m in range(first, last + 1, step)]


def _numbers(value: Any) -> Any:
    """The builder keeps some inputs as strings; AlgoTest expects numbers."""
    if isinstance(value, dict):
        return {k: _numbers(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_numbers(v) for v in value]
    if isinstance(value, str):
        try:
            n = float(value)
        except ValueError:
            return value
        return int(n) if n.is_integer() else n
    return value


_NUMERIC_KEYS = {"Value", "ReentryCount", "ProfitReaches", "LockProfit", "IncreaseBy", "TrailBy",
                 "InstrumentMove", "StopLossMove", "LowerRange", "UpperRange", "Multiplier", "Adjustment"}


def _coerce(node: Any) -> Any:
    if isinstance(node, list):
        return [_coerce(v) for v in node]
    if not isinstance(node, dict):
        return node
    out = {}
    for k, v in node.items():
        if k in _NUMERIC_KEYS and isinstance(v, str):
            out[k] = _numbers(v)
        else:
            out[k] = _coerce(v)
    return out


def normalize_strategy(strategy: dict) -> dict:
    """Builder output → AlgoTest's own definition shape. Done once per job; slots
    then differ only in the entry time."""
    s = _coerce(copy.deepcopy(strategy))
    ticker = str(s.get("Ticker") or "").upper()
    if ticker in ("BTCUSD", "ETHUSD"):
        s["Ticker"] = f"DELTA_{ticker}"
    if s.get("DelayRestartTime") is None:
        s.pop("DelayRestartTime", None)
    s.setdefault("MaxPositionInADay", 1)
    s.setdefault("ReentryTimeRestriction", "None")
    s.setdefault("SkipInitialCandles", 0)
    s.setdefault("StopMonitoringTime", "None")
    # a lazy (idle) leg's id IS its name: main legs point at it with NextLegRef (AlgoTest exports do the same)
    for name, leg in (s.get("IdleLegConfigs") or {}).items():
        leg["id"] = name
    for leg in [*(s.get("ListOfLegConfigs") or []), *(s.get("IdleLegConfigs") or {}).values()]:
        leg.setdefault("id", secrets.token_hex(4))
        # AlgoTest's site sends a Lazy Leg re-entry as NextLegRef: [names] + ReentryWait (a bare string is "Bad Object")
        for key in ("LegReentrySL", "LegReentryTP"):
            node = leg.get(key)
            if isinstance(node, dict) and node.get("Type") == "ReentryType.NextLeg" and isinstance(node.get("Value"), dict):
                ref = node["Value"].get("NextLegRef")
                node["Value"]["NextLegRef"] = [ref] if isinstance(ref, str) else list(ref or [])
                node["Value"].setdefault("ReentryWait", 0)
        if (leg.get("LegRangeBreakout") or {}).get("Type") == "RangeBreakoutType.None":
            leg.pop("LegRangeBreakout")
        _algotest_off_shapes(leg)
    _algotest_off_shapes(s)
    return s


# How an AlgoTest export (.algtst) writes a switched-off setting: key → empty Value
_OFF_VALUE: dict[str, Any] = {
    "LegStopLoss": 0, "LegTarget": 0, "LegMomentum": 0, "LegTrailSL": {}, "LegReentrySL": {}, "LegReentryTP": {},
    "OverallSL": 0, "OverallTgt": 0, "OverallMomentum": 0, "OverallReentrySL": {}, "OverallReentryTgt": {},
    "LockAndTrail": {}, "OverallTrailSL": {},
}


def _algotest_off_shapes(node: dict) -> None:
    for key, empty in _OFF_VALUE.items():
        if isinstance(node.get(key), dict) and node[key].get("Type") == "None":
            node[key] = {"Type": "None", "Value": copy.copy(empty)}
    if isinstance(node.get("LegMomentum"), dict):
        node["LegMomentum"].setdefault("Time", None)


def algotest_payload(payload: dict) -> dict:
    """Builder request → AlgoTest's request: only its keys, its attributes, its definition."""
    strategy = normalize_strategy(payload["strategy"])
    positional = "True" if "Positional" in str(strategy.get("StrategyType")) else "False"
    out = {
        "strategy_id": None,  # AlgoTest's page sends both as null for an unsaved strategy
        "name": payload.get("name"),
        "start_date": payload.get("start_date"),
        "end_date": payload.get("end_date"),
        "strategy": strategy,
        "attributes": {"template": "Straddle920", "positional": positional},
    }
    return out


def _set_entry_time_only(strategy: dict, hhmm: str) -> dict:
    s = copy.deepcopy(strategy)
    hour, minute = (int(x) for x in hhmm.split(":"))
    found = 0

    def walk(node: Any) -> None:
        nonlocal found
        if isinstance(node, dict):
            if node.get("IndicatorName") == "IndicatorType.TimeIndicator":
                node["Parameters"] = {**(node.get("Parameters") or {}), "Hour": hour, "Minute": minute}
                found += 1
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(s.get("EntryIndicators"))
    if found != 1:
        raise ScanError("The strategy must have exactly one entry time")
    return s


# Delta's "Today" options expire at 17:30 IST. AlgoTest's SITE refuses a strategy that enters before
# 17:30 and exits at/after it ("When entry time is before 17:30, exit time must be before 17:30"); its
# backtest API accepts it and closes those trades at the 17:30 expiry. Scans keep the strategy's own
# exit (results as built); only strategies sent to the AlgoTest site (portfolio import) get exit 17:29
# for an entry before 17:30 (same trades: they were closed at 17:30 anyway). Entries from 17:30 on
# always keep their own exit.
EXPIRY_HHMM = "17:30"
EXIT_BEFORE_EXPIRY = (17, 29)


def _time_params(node: Any) -> list[dict]:
    out: list[dict] = []

    def walk(n: Any) -> None:
        if isinstance(n, dict):
            if n.get("IndicatorName") == "IndicatorType.TimeIndicator":
                n.setdefault("Parameters", {})
                out.append(n["Parameters"])
            for v in n.values():
                walk(v)
        elif isinstance(n, list):
            for v in n:
                walk(v)

    walk(node)
    return out


def _param_hhmm(p: dict) -> str:
    return f"{int(p.get('Hour', 0)):02d}:{int(p.get('Minute', 0)):02d}"


def fit_expiry(strategy: dict) -> dict:
    """For the AlgoTest site: crypto entry before 17:30 with exit at/after 17:30 → exit 17:29 (in place)."""
    if "USD" not in str(strategy.get("Ticker") or "").upper():
        return strategy
    entry = _time_params(strategy.get("EntryIndicators"))
    if len(entry) != 1 or _param_hhmm(entry[0]) >= EXPIRY_HHMM:
        return strategy
    for p in _time_params(strategy.get("ExitIndicators")):
        if _param_hhmm(p) >= EXPIRY_HHMM:
            p["Hour"], p["Minute"] = EXIT_BEFORE_EXPIRY
    return strategy


def set_exit_time(strategy: dict, hhmm: str) -> dict:
    """Copy of the strategy with its exit time set to HH:MM."""
    try:
        hour, minute = (int(x) for x in hhmm.split(":"))
    except ValueError:
        raise ScanError("Exit time must be HH:MM")
    s = copy.deepcopy(strategy)
    params = _time_params(s.get("ExitIndicators"))
    if not params:
        raise ScanError("The strategy has no exit time to change")
    for p in params:
        p["Hour"], p["Minute"] = hour, minute
    return s


def _set_entry_time(strategy: dict, hhmm: str) -> dict:
    """The strategy at one entry time; exit as built."""
    return _set_entry_time_only(strategy, hhmm)


def _result_key(user_id: str, payload: dict, hhmm: str) -> str:
    strategy = _set_entry_time(payload["strategy"], hhmm)
    for leg in [*(strategy.get("ListOfLegConfigs") or []), *(strategy.get("IdleLegConfigs") or {}).values()]:
        leg.pop("id", None)  # random per job, not part of the definition
    blob = json.dumps([user_id, payload["start_date"], payload["end_date"], strategy], sort_keys=True, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()


def find_trade_rows(response: Any) -> Optional[list]:
    """`trade_wise_results` wherever it sits in the response."""
    if isinstance(response, dict):
        if isinstance(response.get("trade_wise_results"), list):
            return response["trade_wise_results"]
        for v in response.values():
            rows = find_trade_rows(v)
            if rows is not None:
                return rows
    elif isinstance(response, list):
        for v in response[:5]:
            if isinstance(v, dict):
                rows = find_trade_rows(v)
                if rows is not None:
                    return rows
    return None


# ── usage count ─────────────────────────────────────────────────────────────────
def preview(payload: dict, hhmm: str, raw: bool = False) -> dict:
    """The exact request body one entry time would send. Sends nothing."""
    if not (payload.get("strategy") or {}).get("ListOfLegConfigs"):
        raise ScanError("Add at least one leg")
    if not raw:
        payload = algotest_payload(payload)
    return {**payload, "strategy": _set_entry_time(payload["strategy"], time_slots(hhmm, hhmm, 1)[0]), "source": "WEB"}


def _usage_id(user_id: str) -> str:
    return f"{user_id}:{datetime.now(IST):%Y-%m-%d}"


def used_today(user_id: str) -> int:
    return int((_db()[USAGE].find_one({"_id": _usage_id(user_id)}) or {}).get("count") or 0)


def _count_submit(user_id: str) -> None:
    _db()[USAGE].update_one({"_id": _usage_id(user_id)}, {"$inc": {"count": 1}}, upsert=True)


# ── jobs ───────────────────────────────────────────────────────────────────────
def is_running(job_id: str) -> bool:
    return any(not t.done() and j == job_id for t, j in _tasks.values())


def _update(job_id: str, **fields: Any) -> None:
    _db()[JOBS].update_one({"_id": ObjectId(job_id)}, {"$set": fields})


def _set_slot(job_id: str, index: int, **fields: Any) -> None:
    _update(job_id, **{f"slots.{index}.{k}": v for k, v in fields.items()})


def create_job(user_id: str, *, name: str, payload: dict, window_start: str, window_end: str,
               step_minutes: int, gap_seconds: int, batch_size: int = DEFAULT_BATCH, per_minute: int = DEFAULT_PER_MINUTE,
               limit: Optional[int] = None, raw: bool = False, account: str = "primary") -> str:
    if not (payload.get("strategy") or {}).get("ListOfLegConfigs"):
        raise ScanError("Add at least one leg")
    if not payload.get("start_date") or not payload.get("end_date") or payload["start_date"] > payload["end_date"]:
        raise ScanError("Choose a valid from date and to date")
    times = time_slots(window_start, window_end, step_minutes)
    if limit:
        times = times[:limit]
    if len(times) > MAX_SLOTS:
        raise ScanError(f"{len(times)} times is too many (max {MAX_SLOTS})")
    if not raw:  # raw = AlgoTest request pasted by the user: sent exactly as given
        payload = algotest_payload(payload)
    _set_entry_time(payload["strategy"], times[0])  # validate before anything is sent
    doc = {
        "user_id": user_id,
        "name": name.strip() or "Time scan",
        "payload": payload,
        "raw": raw,
        "window_start": window_start,
        "window_end": window_end,
        "step_minutes": step_minutes,
        "gap_seconds": max(MIN_GAP_SECONDS, gap_seconds),
        "batch_size": min(MAX_BATCH, max(1, batch_size)),
        "per_minute": max(1, per_minute),
        "account": account or "primary",
        "status": "paused",
        "message": "",
        "created_at": _now(),
        "started_at": None,
        "finished_at": None,
        "slots": [{"time": t, "status": "pending", "key": _result_key(user_id, payload, t)} for t in times],
    }
    return str(_db()[JOBS].insert_one(doc).inserted_id)


def get_job(user_id: str, job_id: str) -> dict:
    try:
        doc = _db()[JOBS].find_one({"_id": ObjectId(job_id), "user_id": user_id})
    except Exception:
        doc = None
    if not doc:
        raise ScanError("Scan not found")
    doc["_id"] = str(doc["_id"])
    if doc["status"] == "running" and not is_running(doc["_id"]):  # server restarted mid-run
        doc["status"], doc["message"] = "paused", "Server restarted — press Resume"
        for s in doc["slots"]:
            if s["status"] == "running":
                s["status"] = "pending"
        _update(doc["_id"], status=doc["status"], message=doc["message"], slots=doc["slots"])
    return doc


def start(user_id: str, job_id: str, batch_size: Optional[int] = None, gap_seconds: Optional[int] = None,
          per_minute: Optional[int] = None) -> None:
    """Start or resume: every slot not yet completed is (re)queued."""
    job = get_job(user_id, job_id)
    account = job.get("account") or "primary"
    busy = running_job(user_id, account)
    if busy:
        raise ScanError("This AlgoTest account already has a backtest in progress — stop it, wait for it to finish, or pick the other account")
    if batch_size:  # Resume with a smaller batch / longer gap after a limit error
        _update(job_id, batch_size=min(MAX_BATCH, max(1, batch_size)))
    if gap_seconds:
        _update(job_id, gap_seconds=max(MIN_GAP_SECONDS, gap_seconds))
    if per_minute:
        _update(job_id, per_minute=max(1, per_minute))
    for s in job["slots"]:
        if s["status"] != "completed":
            s["status"], s["error"] = "pending", ""
    _update(job_id, status="running", message="", slots=job["slots"], started_at=job["started_at"] or _now(),
            finished_at=None)
    task = asyncio.get_running_loop().create_task(_run(user_id, job_id), name="strategy_time_scan")
    _tasks[session_uid(user_id, account)] = (task, job_id)


def stop(user_id: str, job_id: str) -> None:
    job = get_job(user_id, job_id)
    if job["status"] != "running":
        return
    for task, running_id in _tasks.values():
        if running_id == job_id:
            task.cancel()
    for s in job["slots"]:
        if s["status"] == "running":
            s["status"] = "pending"
    _update(job_id, status="paused", message="Stopped by you", slots=job["slots"])


async def _backtest(user_id: str, body: dict) -> Any:
    """One POST + status polling + result fetch. A refused POST raises RateLimited."""
    _count_submit(user_id)
    try:
        started = await algotest_client.request(user_id, "POST", "/backtest", json_body=body, timeout=60.0, _retry=False)
    except algotest_client.AlgoTestError as exc:
        if "-> 429" in str(exc):
            raise RateLimited(_retry_after(str(exc)), str(exc))
        raise
    backtest_id = started.get("backtest_id") if isinstance(started, dict) else None
    if not backtest_id:
        raise ScanError(f"AlgoTest returned no backtest_id: {str(started)[:200]}")
    deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        await asyncio.sleep(POLL_SECONDS)
        try:
            state = await algotest_client.request(user_id, "GET", f"/backtest_status/{backtest_id}")
            status = str((state or {}).get("status") or "").lower()
            if status == "completed":
                return await algotest_client.request(user_id, "GET", f"/backtest/{backtest_id}", timeout=120.0)
        except algotest_client.AlgoTestError as exc:
            if "-> 429" not in str(exc):
                raise
            await asyncio.sleep(_retry_after(str(exc)) + 5)  # the backtest is already running: just poll later
            continue
        if status == "failed":
            raise ScanError("AlgoTest says the backtest failed")
    raise ScanError("Timed out waiting for AlgoTest")


async def _run_slot(user_id: str, sid: str, job_id: str, payload: dict, index: int, slot: dict, delay: float,
                    halt: asyncio.Event, pace: _Pace) -> Optional[str]:
    """Backtest one entry time. Returns the error text on failure, else None."""
    await asyncio.sleep(delay)
    if halt.is_set():  # another request in this batch was refused: send nothing more
        return None
    began = time.monotonic()
    _set_slot(job_id, index, status="running", started_at=_now(), error="", cached=False)
    body = {**payload, "strategy": _set_entry_time(payload["strategy"], slot["time"]), "source": "WEB"}

    def failed(text: str) -> str:
        _set_slot(job_id, index, status="failed", error=text, finished_at=_now(),
                  seconds=round(time.monotonic() - began, 1))
        log.warning("[strategy scan] %s %s failed: %s", job_id, slot["time"], text)
        if any(w in text.lower() for w in _LIMIT_WORDS):
            halt.set()
        return text

    response = None
    for attempt in range(MAX_RATE_RETRIES + 1):
        if halt.is_set():
            return None
        await pace.acquire()
        try:
            response = await _backtest(sid, body)
            break
        except RateLimited as exc:
            rate = pace.refused(exc.seconds)
            _update(job_id, per_minute=rate,
                    message=f"AlgoTest rate limit: waiting {int(exc.seconds) + 5}s, then continuing at {rate}/min")
            log.warning("[strategy scan] %s %s rate limited (%s) → %d/min", job_id, slot["time"], exc, rate)
            if attempt == MAX_RATE_RETRIES:
                return failed(f"Still rate limited after {MAX_RATE_RETRIES} waits: {exc}"[:300])
        except (algotest_client.AlgoTestError, ScanError) as exc:
            return failed(str(exc)[:300])
    if response is None:
        return None
    rows = find_trade_rows(response)
    if rows is None:
        keys = list(response)[:10] if isinstance(response, dict) else type(response).__name__
        # keep the answer so the parser can be fixed without calling AlgoTest again
        _db()[JOBS].update_one({"_id": ObjectId(job_id)},
                               {"$set": {"unparsed_sample": json.dumps(response, default=str)[:200_000]}})
        halt.set()
        return failed(f"Unknown result format: {keys}")
    _db()[RESULTS].replace_one(
        {"_id": slot["key"]},
        {"_id": slot["key"], "user_id": user_id, "entry_time": slot["time"], "trades": rows,
         "algotest_summary": response.get("summary") if isinstance(response, dict) else None, "saved_at": _now()},
        upsert=True,
    )
    _set_slot(job_id, index, status="completed", finished_at=_now(),
              seconds=round(time.monotonic() - began, 1), trade_count=len(rows))
    log.info("[strategy scan] %s %s ok trades=%d", job_id, slot["time"], len(rows))
    if not halt.is_set() and pace.cooldown_until <= time.monotonic():
        _update(job_id, message="")
    return None


async def _run(user_id: str, job_id: str) -> None:
    failures = 0
    sent = False
    try:
        job = get_job(user_id, job_id)
        sid = session_uid(user_id, job.get("account"))
        payload = job["payload"]
        size = job.get("batch_size") or 1
        pace = _Pace(job.get("per_minute") or DEFAULT_PER_MINUTE)
        pending: list[tuple[int, dict]] = []
        for index, slot in enumerate(job["slots"]):
            if slot["status"] == "completed":
                continue
            if _db()[RESULTS].find_one({"_id": slot["key"], "user_id": user_id}, {"_id": 1}):
                _set_slot(job_id, index, status="completed", cached=True, finished_at=_now(), seconds=0)
                continue
            pending.append((index, slot))
        while pending:
            batch, pending = pending[:size], pending[size:]
            if sent:
                await asyncio.sleep(job["gap_seconds"] * random.uniform(1.0, 1.4))
            sent = True
            halt = asyncio.Event()
            tasks = [asyncio.ensure_future(_run_slot(user_id, sid, job_id, payload, index, slot, n * STAGGER_SECONDS, halt, pace))
                     for n, (index, slot) in enumerate(batch)]
            try:
                errors = await asyncio.gather(*tasks)
            finally:
                for t in tasks:  # Stop / crash: leave nothing running behind
                    t.cancel()
            if halt.is_set():
                text = next(e for e in errors if e)
                _update(job_id, status="paused", message=f"Paused for safety — AlgoTest refused or answered unexpectedly: {text}")
                return
            for error in errors:
                failures = failures + 1 if error else 0
                if failures >= MAX_CONSECUTIVE_FAILURES:
                    _update(job_id, status="paused", message=f"Paused for safety — {failures} failures in a row: {error}")
                    return
        slots = get_job_slots(job_id)
        failed = sum(1 for s in slots if s["status"] == "failed")
        _update(job_id, status="completed", finished_at=_now(),
                message=f"{failed} time(s) failed — press Resume to retry them" if failed else "")
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.exception("[strategy scan] %s crashed", job_id)
        _update(job_id, status="paused", message=f"Scan error: {type(exc).__name__}: {exc}"[:300])


def _hhmm(indicators: Any) -> str:
    found: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            if node.get("IndicatorName") == "IndicatorType.TimeIndicator":
                p = node.get("Parameters") or {}
                found.append(f"{int(p.get('Hour', 0)):02d}:{int(p.get('Minute', 0)):02d}")
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(indicators)
    return found[0] if found else ""


def summary(doc: dict) -> dict:
    """One-line description of a scan's configuration, for the history list."""
    payload = doc.get("payload") or {}
    strategy = payload.get("strategy") or {}
    legs = strategy.get("ListOfLegConfigs") or []
    slots = doc.get("slots") or []
    done = [s["time"] for s in slots if s.get("status") == "completed"]
    return {
        "_id": str(doc["_id"]),
        "name": doc.get("name"),
        "created_at": doc.get("created_at"),
        "status": doc.get("status"),
        "account": doc.get("account") or "primary",
        "mark": doc.get("mark") or "",
        "selected": doc.get("selected") or [],
        "rerun_of": doc.get("rerun_of") or "",
        "ticker": strategy.get("Ticker"),
        "legs": [f"{str(l.get('PositionType', '')).split('.')[-1]} {str(l.get('InstrumentKind', '')).split('.')[-1]}" for l in legs],
        "exit_time": _hhmm(strategy.get("ExitIndicators")),
        "start_date": payload.get("start_date"),
        "end_date": payload.get("end_date"),
        "window": f"{doc.get('window_start')} → {doc.get('window_end')} / {doc.get('step_minutes')} min",
        "total": len(slots),
        "completed": len(done),
        "failed": sum(1 for s in slots if s.get("status") == "failed"),
        "first_done": done[0] if done else "",
        "last_done": done[-1] if done else "",
    }


def get_job_slots(job_id: str) -> list[dict]:
    return (_db()[JOBS].find_one({"_id": ObjectId(job_id)}, {"slots": 1}) or {}).get("slots") or []
