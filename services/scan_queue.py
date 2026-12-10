"""
scan_queue.py
─────────────
A queue of previous Crypto → Strategy backtests to run again WITHOUT Target Profit, one backtest per
AlgoTest account at a time: when an account's backtest finishes, the next queued one goes to it.

  • enqueue(user, source job ids) → queue items; each source backtest is queued once, and two sources
    that come to the same definition (strategy without target, dates, window, step) only once.
  • A new backtest = the source's definition with every Target Profit removed (per-leg target and
    overall target, plus their re-entry settings), same dates / window / step / pacing, named
    "<source name>-WO-TG-" (a trailing "-" of the source name is not doubled). It is linked to its
    source (rerun_of), so the Previous backtests row shows its progress.
  • run_forever() is the worker (started in main.py). Only one server process works the queue at a
    time (a lease in Mongo), so two uvicorn servers on the same database never start the same item.
    A backtest that got interrupted (server reload, safety pause) is resumed, a few times.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from services import algotest_client
from services import strategy_time_scan as scan
from shared.logging.logger import get_logger

log = get_logger(__name__)

QUEUE = "strategy_scan_queue"
LOCK = "strategy_scan_queue_lock"
ACCOUNTS = "strategy_scan_accounts"
SUFFIX = "-WO-TG-"
TICK_SECONDS = 20
LEASE_SECONDS = 60
STALE_SECONDS = 15 * 60  # a running backtest with no slot activity for this long has no live task behind it
RESUME_WAIT_SECONDS = 150  # between automatic resumes of one backtest (a rate-limit pause needs a wait)
MAX_RESUMES = 4
CLAIM_TIMEOUT_SECONDS = 120
NO_TARGET = {"Type": "None", "Value": 0}
NO_REENTRY = {"Type": "None", "Value": {}}
_OWNER = f"{os.getpid()}-{os.urandom(3).hex()}"


def _db():
    return scan._db()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: Optional[datetime] = None) -> str:
    return (dt or _now()).isoformat()


def _off(node: Any) -> bool:
    return not node or node.get("Type") in (None, "None")


def has_target(strategy: dict) -> bool:
    """Target Profit set anywhere: a leg's, the overall one, or a re-entry on target."""
    legs = (strategy.get("ListOfLegConfigs") or []) + list((strategy.get("IdleLegConfigs") or {}).values() if isinstance(strategy.get("IdleLegConfigs"), dict) else [])
    for leg in legs:
        if isinstance(leg, dict) and (not _off(leg.get("LegTarget")) or not _off(leg.get("LegReentryTP"))):
            return True
    return not _off(strategy.get("OverallTgt")) or not _off(strategy.get("OverallReentryTgt"))


def without_target(strategy: dict) -> dict:
    """A copy of the strategy with every Target Profit switched off."""
    out = copy.deepcopy(strategy)
    legs = list(out.get("ListOfLegConfigs") or [])
    idle = out.get("IdleLegConfigs")
    if isinstance(idle, dict):
        legs += list(idle.values())
    for leg in legs:
        if isinstance(leg, dict):
            if "LegTarget" in leg:
                leg["LegTarget"] = dict(NO_TARGET)
            if "LegReentryTP" in leg:
                leg["LegReentryTP"] = copy.deepcopy(NO_REENTRY)
    if "OverallTgt" in out:
        out["OverallTgt"] = dict(NO_TARGET)
    if "OverallReentryTgt" in out:
        out["OverallReentryTgt"] = copy.deepcopy(NO_REENTRY)
    return out


def new_name(name: str) -> str:
    return (name or "scan").strip().rstrip("-").rstrip() + SUFFIX


def _content_key(src: dict) -> str:
    p = src["payload"]
    body = {"strategy": without_target(p["strategy"]), "start": p.get("start_date"), "end": p.get("end_date"),
            "window": [src.get("window_start"), src.get("window_end")], "step": src.get("step_minutes"), "raw": bool(src.get("raw"))}
    return hashlib.sha1(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()


def enqueue(user_id: str, source_ids: list[str]) -> dict:
    """Queue these backtests (sources in the given order). → {queued, skipped: [{name, why}]}"""
    coll = _db()[QUEUE]
    coll.create_index([("user_id", 1), ("src_job_id", 1)], unique=True)
    queued: list[str] = []
    skipped: list[dict] = []
    seen = {d["key"] for d in coll.find({"user_id": user_id}, {"key": 1})}
    for sid in source_ids:
        src = scan.get_job(user_id, sid)
        if not has_target(src["payload"]["strategy"]):
            skipped.append({"name": src.get("name"), "why": "no Target Profit set"})
            continue
        key = _content_key(src)
        if key in seen:
            skipped.append({"name": src.get("name"), "why": "same as one already queued"})
            continue
        try:
            coll.insert_one({"user_id": user_id, "src_job_id": sid, "src_name": src.get("name"), "name": new_name(src.get("name") or ""),
                             "key": key, "status": "pending", "account": None, "new_job_id": None, "resumes": 0,
                             "created_at": _iso(), "seq": coll.count_documents({"user_id": user_id})})
        except DuplicateKeyError:
            skipped.append({"name": src.get("name"), "why": "already queued"})
            continue
        seen.add(key)
        queued.append(new_name(src.get("name") or ""))
    return {"queued": queued, "skipped": skipped}


# ── one worker at a time ──────────────────────────────────────────────────────────────────────
def _hold_lease() -> bool:
    now = _now()
    try:
        doc = _db()[LOCK].find_one_and_update(
            {"_id": "worker", "$or": [{"owner": _OWNER}, {"until": {"$lt": _iso(now)}}]},
            {"$set": {"owner": _OWNER, "until": _iso(now + timedelta(seconds=LEASE_SECONDS))}},
            upsert=True, return_document=ReturnDocument.AFTER)
    except DuplicateKeyError:  # someone else holds a live lease
        return False
    return bool(doc) and doc.get("owner") == _OWNER


# ── accounts ──────────────────────────────────────────────────────────────────────────────────
def _accounts(user_id: str) -> list[str]:
    ids = ["primary"] + [d["aid"] for d in _db()[ACCOUNTS].find({"user_id": user_id}).sort("created_at", 1) if d.get("aid")]
    return list(dict.fromkeys(ids))


def _logged_in(user_id: str, account: str) -> bool:
    return bool(algotest_client.session_status(scan.session_uid(user_id, account)).get("logged_in"))


def _heartbeat_age(job: dict) -> float:
    """seconds since the backtest last did anything"""
    stamps = [job.get("started_at")] + [s.get(k) for s in job.get("slots") or [] for k in ("started_at", "finished_at")]
    latest = max((s for s in stamps if s), default=None)
    if not latest:
        return 1e9
    try:
        return (_now() - datetime.fromisoformat(latest)).total_seconds()
    except ValueError:
        return 1e9


def _busy_elsewhere(user_id: str, account: str, mine: Optional[str]) -> bool:
    """a live backtest on this account that this queue did not start (run by hand, maybe in the other server)"""
    for j in _db()[scan.JOBS].find({"user_id": user_id, "status": "running"}):
        if (j.get("account") or "primary") != account or str(j["_id"]) == mine:
            continue
        if scan.is_running(str(j["_id"])) or _heartbeat_age(j) < STALE_SECONDS:
            return True
    return False


# ── the work ──────────────────────────────────────────────────────────────────────────────────
def _launch(user_id: str, item: dict, account: str) -> str:
    src = scan.get_job(user_id, item["src_job_id"])
    payload = {**src["payload"], "strategy": without_target(src["payload"]["strategy"])}
    new_id = scan.create_job(
        user_id, name=item["name"], payload=payload, window_start=src.get("window_start") or "21:00", window_end=src.get("window_end") or "08:00",
        step_minutes=int(src.get("step_minutes") or 5), gap_seconds=int(src.get("gap_seconds") or scan.DEFAULT_GAP_SECONDS),
        batch_size=int(src.get("batch_size") or scan.DEFAULT_BATCH), per_minute=int(src.get("per_minute") or scan.DEFAULT_PER_MINUTE),
        raw=bool(src.get("raw")), account=account)
    scan._update(new_id, rerun_of=str(src["_id"]), queued=True)
    _db()[QUEUE].update_one({"_id": item["_id"]}, {"$set": {"new_job_id": new_id, "account": account, "status": "running",
                                                            "started_at": _iso(), "resumes": 0}})
    scan.start(user_id, new_id)
    log.info("[scan queue] %s → account %s (%s)", item["name"], account, new_id)
    return new_id


def _step_account(user_id: str, account: str, blocked: set[str]) -> None:
    coll = _db()[QUEUE]
    item = coll.find_one({"user_id": user_id, "account": account, "status": "running"})
    if item:
        job = _db()[scan.JOBS].find_one({"_id": ObjectId(item["new_job_id"])}) or {}
        status = job.get("status")
        if status == "completed":
            coll.update_one({"_id": item["_id"]}, {"$set": {"status": "done", "finished_at": _iso(), "message": job.get("message", "")}})
            item = None
        elif status == "running" and (scan.is_running(item["new_job_id"]) or _heartbeat_age(job) < STALE_SECONDS):
            return  # working
        else:  # paused / stale: pick it up again, a few times
            last = item.get("resumed_at")
            if last and (_now() - datetime.fromisoformat(last)).total_seconds() < RESUME_WAIT_SECONDS:
                return
            if item.get("resumes", 0) >= MAX_RESUMES:
                coll.update_one({"_id": item["_id"]}, {"$set": {"status": "stalled", "message": job.get("message", "")}})
                blocked.add(account)  # something is wrong with this account: leave it to the user
                log.warning("[scan queue] %s stalled on account %s: %s", item["name"], account, job.get("message"))
                return
            try:
                scan.start(user_id, item["new_job_id"])
                coll.update_one({"_id": item["_id"]}, {"$inc": {"resumes": 1}, "$set": {"resumed_at": _iso()}})
                log.info("[scan queue] resumed %s on account %s", item["name"], account)
            except scan.ScanError as exc:
                log.warning("[scan queue] cannot resume %s: %s", item["name"], exc)
            return
    if account in blocked or coll.find_one({"user_id": user_id, "account": account, "status": "stalled"}):
        return  # a stalled backtest on this account: nothing new goes there until the user looks at it
    if _busy_elsewhere(user_id, account, None) or scan.running_job(user_id, account):
        return
    if not _logged_in(user_id, account):
        return
    claimed = coll.find_one_and_update({"user_id": user_id, "status": "pending"}, {"$set": {"status": "claiming", "account": account, "claimed_at": _iso()}},
                                       sort=[("seq", 1)], return_document=ReturnDocument.AFTER)
    if not claimed:
        return
    try:
        _launch(user_id, claimed, account)
    except Exception as exc:  # noqa: BLE001
        log.exception("[scan queue] could not start %s on %s", claimed.get("name"), account)
        coll.update_one({"_id": claimed["_id"]}, {"$set": {"status": "pending", "account": None, "error": f"{type(exc).__name__}: {exc}"[:300]}})
        blocked.add(account)


def _tick() -> None:
    coll = _db()[QUEUE]
    cutoff = _iso(_now() - timedelta(seconds=CLAIM_TIMEOUT_SECONDS))
    coll.update_many({"status": "claiming", "claimed_at": {"$lt": cutoff}}, {"$set": {"status": "pending", "account": None}})
    for user_id in coll.distinct("user_id", {"status": {"$in": ["pending", "running"]}}):
        blocked: set[str] = set()
        for account in _accounts(user_id):
            _step_account(user_id, account, blocked)


async def run_forever() -> None:
    log.info("[scan queue] worker %s up", _OWNER)
    while True:
        try:
            if _hold_lease():
                _tick()
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            log.exception("[scan queue] tick failed")
        await asyncio.sleep(TICK_SECONDS)


def status(user_id: str) -> list[dict]:
    return [{k: d.get(k) for k in ("src_name", "name", "status", "account", "new_job_id", "resumes", "message", "error")}
            for d in _db()[QUEUE].find({"user_id": user_id}).sort("seq", 1)]
