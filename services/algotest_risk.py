"""
services/algotest_risk.py
─────────────────────────
Our-side Target / StopLoss / Lock / Trail SL on AlgoTest strategies.

Why: AlgoTest can't set a trailing SL at broker level for crypto, so we
watch the AlgoTest positions ourselves and, when a rule hits, call
AlgoTest's own square-off for every open strategy in the rule's scope.

Scopes (same levels FastForward2 has):
  - "all"      : every strategy in that environment  (Broker Settings, no broker selected)
  - "broker"   : every strategy on one AlgoTest broker account
                 (Broker Settings with that broker selected in the sidebar)
  - "group"    : one AlgoTest portfolio group        (group row "Risk")
  - "strategy" : one AlgoTest execution              (strategy row "Risk")

Flow (loop every LOOP_SECONDS):
  1. AlgoTest is polled ONLY for position data (entries/exits), at most
     once per POSITIONS_POLL_SECONDS per user+environment — never per tick
  2. live prices come from OUR tick socket (ltp_cache, fed by
     algo.websocket); open-leg tokens are subscribed on Delta's feed and
     pushed to the page over /algo/ws/update (api/live_broadcast.py), so
     the page computes the same MTM client-side. AlgoTest's last_saw_price
     only as a fallback until our first tick for a token arrives.
     MTM in ₹, same math as FastForward2 (utils/deltaPnl.ts): crypto legs
     = per-unit × qty × contract value (BTC 0.001 / ETH 0.01) × ₹85
  3. risk.evaluator.evaluate_risk (same engine + same config shape as the
     FastForward2 broker SL modal: StopLoss, Target, LockAndTrail,
     OverallTrailSL) -> on hit: PUT /execution/v2/square-off/{id} for each
     open execution in scope

Rules persist in Mongo `algotest_trail_risk`,
_id = "<user_id>:<environment>:<scope>:<target_id>".
Status: ACTIVE -> SQUARING -> HIT  (FAILED after MAX_SQUARE_OFF_ATTEMPTS,
CLOSED when everything in scope exited on AlgoTest's side, DISABLED by user).
"""

from __future__ import annotations

import asyncio
import time
import json
from datetime import datetime, timedelta, timezone
from typing import Optional

from api import live_broadcast
from risk.broker_risk import build_broker_risk_config
from risk.evaluator import PeakWindow, evaluate_risk
from risk.models import RiskDecision, TrailingMode
from services import algotest_client
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger
from shared.market.delta_instrument_cache import subscribe_tokens_background
from shared.market.ltp_cache import get_ltp_cache

log = get_logger(__name__)

COLLECTION = "algotest_trail_risk"
# Latest AlgoTest positions per user+environment, with backend-computed MTM
# — captured every POSITIONS_POLL_SECONDS for every logged-in AlgoTest user
# whether or not a page is open; also seeds the cache after a restart.
POSITIONS_COLLECTION = "algotest_positions"
# rule live state (MTM / peak / lock) written to Mongo at least this often
STATE_PERSIST_SECONDS = 5.0
SESSIONS_REFRESH_SECONDS = 60.0
# Closed strategies the user archived on our page: hidden everywhere and
# left out of every MTM (page totals, risk rules, snapshots).
ARCHIVE_COLLECTION = "algotest_archived"
SCOPES = ("all", "broker", "group", "strategy")
BROKERS_CACHE_SECONDS = 600.0
LOOP_SECONDS = 1.0
# AlgoTest positions API: polled every 10s (entries/exits/squared-off show
# up within ~10s); prices come from our own socket, never from this.
POSITIONS_POLL_SECONDS = 10.0
# Position data older than this (AlgoTest unreachable) is too stale to act
# on — skip evaluation rather than square off on a leg that may be gone.
STALE_POSITIONS_SECONDS = 120.0
# 2 tries, then Telegram "failed — take action"
MAX_SQUARE_OFF_ATTEMPTS = 2
# consecutive failed AlgoTest position fetches before the Telegram alert
MAX_FETCH_FAILURES = 2
RETRY_SQUARE_OFF_SECONDS = 3.0
# AlgoTest StrategyStatus values (Live, PendingLive, SquaredOff, Stopped, Error)
TERMINAL_STATUSES = ("SquaredOff", "Stopped", "Error")

# Delta Exchange India: fixed ₹85/$ and contract value per lot — same
# constants as algo-admin utils/deltaPnl.ts (FastForward2).
DELTA_USD_INR_RATE = 85.0
DELTA_CONTRACT_VALUE = {"BTC": 0.001, "ETH": 0.01}

_risks: dict[str, dict] = {}                 # key -> rule doc (in memory)
_peak_windows: dict[str, PeakWindow] = {}
_cache: dict[tuple[str, str], dict] = {}     # (user_id, env) -> {"ts", "executions", "error"}
_fetch_locks: dict[tuple[str, str], asyncio.Lock] = {}
_subscribed: set[str] = set()                # feed tokens already asked of DeltaFeed
_brokers: dict[str, dict] = {}               # user_id -> {"ts", "by_id"}
_outage_alerted: set[tuple[str, str]] = set()  # (user_id, env) already told "monitoring stopped"
# After a failed AlgoTest fetch, wait this long before trying again (no
# per-second hammering while AlgoTest / the session is down).
FETCH_RETRY_SECONDS = 10.0
_fetch_failures: dict[tuple[str, str], int] = {}  # consecutive failed fetches
_state_persisted_at: dict[str, float] = {}        # rule key -> monotonic ts
_snapshot_saved_at: dict[tuple[str, str], float] = {}
_sessions: dict = {"ts": 0.0, "users": []}
_archived: dict[tuple[str, str], set[str]] = {}    # (user, env) -> execution ids


def _coll():
    return get_mongo().raw[COLLECTION]


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def rule_key(user_id: str, environment: str, scope: str, target_id: str) -> str:
    return f"{user_id}:{environment}:{scope}:{target_id}"


def _f(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _delta_underlying(ticker: str) -> str:
    t = str(ticker or "").strip().upper()
    if t.startswith("DELTA_"):
        t = t[6:]
    if t.endswith("USD"):
        t = t[:-3]
    return t if t in DELTA_CONTRACT_VALUE else ""


# ── positions ──────────────────────────────────────────────────────────

def feed_token(leg: dict, is_crypto: bool) -> str:
    """The key our own tick socket / ltp_cache uses for this leg: Delta
    contracts by symbol ("C-BTC-62600-231126"), NSE by bare security id
    (AlgoTest's "NSE_51366" -> "51366")."""
    if is_crypto:
        return str(leg.get("symbol") or "")
    token = str(leg.get("token") or "")
    return token.split("_", 1)[1] if "_" in token else token


def _feed_price(key: str) -> Optional[float]:
    price = get_ltp_cache().get_ltp(key) if key else None
    return float(price) if price else None


def _leg_view(leg: dict, contract_value: float, inr_rate: float, is_crypto: bool, strategy_closed: bool = False) -> dict:
    entry = leg.get("entry_trade") or {}
    exit_ = leg.get("exit_trade") or {}
    is_sell = "sell" in str(leg.get("position") or "").lower()
    qty = _f(entry.get("quantity") or leg.get("quantity"))
    entry_price = _f(entry.get("price")) if entry else None
    exit_price = _f(exit_.get("price")) if exit_ else None
    entered = bool(entry) and entry_price is not None
    # AlgoTest marked the whole strategy squared off but this leg's exit
    # trade isn't in yet: it is NOT open on our side; P&L marks at
    # AlgoTest's last_saw_price until the real exit arrives.
    exit_pending = entered and not exit_ and strategy_closed
    is_open = entered and not exit_ and not strategy_closed
    if exit_pending and leg.get("last_saw_price") is not None:
        exit_price = _f(leg.get("last_saw_price"))

    key = feed_token(leg, is_crypto)
    ltp, source = None, ""
    if is_open:
        ltp = _feed_price(key)
        source = "feed" if ltp is not None else ""
        if ltp is None and leg.get("last_saw_price") is not None:
            ltp, source = _f(leg.get("last_saw_price")), "algotest"

    pnl_native = 0.0
    mark = exit_price if (exit_ or exit_pending) else ltp
    if entered and mark is not None:
        per_unit = (entry_price - mark) if is_sell else (mark - entry_price)
        pnl_native = per_unit * qty * contract_value

    return {
        "id": leg.get("id"),
        "symbol": leg.get("symbol"),
        "token": leg.get("token"),
        "feed_token": key,
        "option": leg.get("option"),
        "strike": leg.get("strike"),
        "expiry": leg.get("expiry_date"),
        "side": "SELL" if is_sell else "BUY",
        "quantity": qty,
        "lot_size": leg.get("lot_size"),
        "entry_price": entry_price,
        "entry_time": entry.get("traded_timestamp") or entry.get("exchange_timestamp"),
        "exit_price": exit_price,
        "exit_time": exit_.get("traded_timestamp") or exit_.get("exchange_timestamp"),
        "ltp": ltp,
        "ltp_source": source,
        "pnl": round(pnl_native * inr_rate, 2),
        "pnl_usd": round(pnl_native, 4) if inr_rate != 1.0 else None,
        "is_open": is_open,
        "exit_pending": exit_pending,
        "entered": entered,
    }


async def broker_names(user_id: str) -> dict[str, dict]:
    """AlgoTest broker accounts by id (alias for display), cached 10 min.
    Failure just means ids show instead of aliases — never fatal."""
    cached = _brokers.get(user_id)
    if cached and time.monotonic() - cached["ts"] < BROKERS_CACHE_SECONDS:
        return cached["by_id"]
    try:
        rows = await algotest_client.fetch_brokers(user_id)
        by_id = {b["id"]: b for b in rows}
    except algotest_client.AlgoTestError as exc:
        log.warning("[algotest risk] broker list failed: %s", exc)
        by_id = (cached or {}).get("by_id", {})
    _brokers[user_id] = {"ts": time.monotonic(), "by_id": by_id}
    return by_id


def execution_view(ex: dict, environment: str, brokers: Optional[dict[str, dict]] = None) -> dict:
    ticker = ex.get("ticker") or (ex.get("config") or {}).get("Ticker") or ""
    underlying = _delta_underlying(ticker)
    contract_value = DELTA_CONTRACT_VALUE[underlying] if underlying else 1.0
    inr_rate = DELTA_USD_INR_RATE if underlying else 1.0
    status = str(ex.get("status") or "").replace("StrategyStatus.", "")
    strategy_closed = status in TERMINAL_STATUSES or ex.get("active_on_server") is False
    legs = [_leg_view(leg, contract_value, inr_rate, bool(underlying), strategy_closed) for leg in (ex.get("legs") or []) if isinstance(leg, dict)]
    open_legs = [leg for leg in legs if leg["is_open"]]
    priced = all(leg["ltp"] is not None for leg in open_legs)
    portfolio = ex.get("portfolio") or {}
    ex_id = str(ex.get("_id") or ex.get("id") or "")
    broker_id = str(ex.get("broker") or "")
    broker_type = str(ex.get("broker_type") or "").replace("Broker.", "")
    if broker_type == "Dummy":
        broker_name = "Forward Test"
    else:
        broker_name = ((brokers or {}).get(broker_id) or {}).get("name") or broker_type or broker_id
    return {
        "id": ex_id,
        "name": ex.get("name") or "",
        "ticker": ticker.replace("DELTA_", ""),
        "is_crypto": bool(underlying),
        "status": status,
        "active_on_server": bool(ex.get("active_on_server")) and status not in TERMINAL_STATUSES,
        "broker_type": broker_type,
        "broker_id": broker_id,
        "broker_name": broker_name,
        "environment": environment,
        "group_id": str(portfolio.get("group_id") or ex_id),
        "group_name": portfolio.get("group_name") or ex.get("name") or "",
        # AlgoTest timestamps are IST wall-clock, no zone marker
        "entry_time": ex.get("entry_time"),
        "exit_time": ex.get("exit_time"),
        "legs": legs,
        "open_legs": len(open_legs),
        "is_open": bool(open_legs),
        "fully_priced": priced,
        # leg ₹ P&L = per-unit move × quantity × pnl_multiplier — lets the
        # page recompute MTM from socket ticks with the backend's own math
        "pnl_multiplier": contract_value * inr_rate,
        "usd_multiplier": contract_value if underlying else None,
        "mtm": round(sum(leg["pnl"] for leg in legs), 2),
    }


def _track_feed_tokens(user_id: str, environment: str, executions: list[dict]) -> None:
    """Open legs' tokens -> /ws/update ltp_update filter, and subscribe any
    new Delta contract on our feed so it actually ticks."""
    tokens: set[str] = set()
    crypto_new: list[str] = []
    for ex in executions:
        is_crypto = bool(_delta_underlying(ex.get("ticker") or (ex.get("config") or {}).get("Ticker") or ""))
        if str(ex.get("status") or "").replace("StrategyStatus.", "") in TERMINAL_STATUSES or ex.get("active_on_server") is False:
            continue
        for leg in ex.get("legs") or []:
            if not isinstance(leg, dict) or not leg.get("entry_trade") or leg.get("exit_trade"):
                continue
            key = feed_token(leg, is_crypto)
            if not key:
                continue
            tokens.add(key)
            if is_crypto and key not in _subscribed:
                crypto_new.append(key)
    live_broadcast.set_external_open_tokens(f"algotest:{user_id}:{environment}", tokens)
    if crypto_new:
        _subscribed.update(crypto_new)
        subscribe_tokens_background(crypto_new)
        log.info("[algotest risk] subscribed %d new Delta token(s) on our feed", len(crypto_new))


async def get_executions(user_id: str, environment: str, max_age: float = POSITIONS_POLL_SECONDS) -> dict:
    """Cached fetch shared by the UI and the loop, so an open page and the
    loop together still hit AlgoTest at most once per max_age per env."""
    ck = (user_id, environment)

    def _usable(e: Optional[dict]) -> bool:
        if not e:
            return False
        if e.get("error"):
            # failed last time: back off instead of retrying every call
            return time.monotonic() - e.get("attempt_ts", 0.0) < min(max_age, FETCH_RETRY_SECONDS)
        return time.monotonic() - e["ts"] < max_age

    entry = _cache.get(ck)
    if _usable(entry):
        return entry
    lock = _fetch_locks.setdefault(ck, asyncio.Lock())
    async with lock:
        entry = _cache.get(ck)
        if _usable(entry):
            return entry
        try:
            executions = await algotest_client.fetch_executions(user_id, environment)
            entry = {"ts": time.monotonic(), "fetched_at": _now_iso(), "executions": executions, "error": ""}
            _fetch_failures[ck] = 0
            _track_feed_tokens(user_id, environment, executions)
            try:
                _remember_executions(user_id, environment, executions)
            except Exception:
                log.exception("[algotest risk] history save failed %s/%s", user_id, environment)
        except algotest_client.AlgoTestError as exc:
            _fetch_failures[ck] = _fetch_failures.get(ck, 0) + 1
            prev = _cache.get(ck) or {}
            # keep the last good data (flagged with the error) — the loop's
            # staleness check decides whether it's still usable
            entry = {"ts": prev.get("ts", 0.0), "fetched_at": prev.get("fetched_at"), "executions": prev.get("executions", []),
                     "error": str(exc), "status_code": exc.status_code, "attempt_ts": time.monotonic()}
        _cache[ck] = entry
        return entry


def risk_config(settings: dict):
    """FastForward2's broker config builder, except Target stays live next to
    Lock / Lock & Trail (the broker modal makes Target display-only once a
    lock is set) — here profit reaching Target squares off, and before that
    the locked floor protects the profit."""
    cfg = build_broker_risk_config(settings)
    target = _f(settings.get("Target"))
    if target > 0:
        cfg.target_enabled = True
        cfg.target_amount = target
    return cfg


# ── execution history + "session window" ─────────────────────────────────
# AlgoTest drops a strategy from /executions once it exited on a previous
# calendar day (a trade entered 9:30 PM and stopped out 2 AM vanishes at
# 12 AM), so its loss disappears from the page. Every execution we poll is
# therefore kept (last seen state) in HISTORY_COLLECTION; the page's
# "Session" tab merges AlgoTest's live list with that history for the
# crypto session day: 5:30 PM IST -> next 5:30 PM IST.
HISTORY_COLLECTION = "algotest_exec_history"
SESSION_START_HOUR, SESSION_START_MINUTE = 17, 30
HISTORY_KEEP_DAYS = 10
_IST = timezone(timedelta(hours=5, minutes=30))
_history_digest: dict[str, str] = {}      # history _id -> digest of last stored doc


def _history_coll():
    return get_mongo().raw[HISTORY_COLLECTION]


def _remember_executions(user_id: str, environment: str, executions: list[dict]) -> None:
    """Upsert each polled execution (only when it changed since last write)."""
    now = _now_iso()
    for ex in executions:
        ex_id = str(ex.get("_id") or ex.get("id") or "")
        if not ex_id:
            continue
        hid = f"{user_id}:{environment}:{ex_id}"
        digest = json.dumps(ex, sort_keys=True, default=str)
        if _history_digest.get(hid) == digest:
            continue
        _history_coll().update_one(
            {"_id": hid},
            {"$set": {"user_id": user_id, "environment": environment, "execution_id": ex_id,
                      "execution": json.loads(digest), "last_seen": now},
             "$setOnInsert": {"first_seen": now}},
            upsert=True)
        _history_digest[hid] = digest


def session_window(now: Optional[datetime] = None) -> tuple[datetime, datetime]:
    """Current crypto session day in IST: [17:30 yesterday|today, +24h)."""
    now = (now or datetime.now(_IST)).astimezone(_IST)
    start = now.replace(hour=SESSION_START_HOUR, minute=SESSION_START_MINUTE, second=0, microsecond=0)
    if now < start:
        start -= timedelta(days=1)
    return start, start + timedelta(days=1)


def _parse_ist(value) -> Optional[datetime]:
    """AlgoTest timestamps are IST wall-clock with no zone marker."""
    if not value:
        return None
    try:
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(float(value), _IST)
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00").replace(" ", "T", 1))
    except ValueError:
        return None
    return dt.replace(tzinfo=_IST) if dt.tzinfo is None else dt.astimezone(_IST)


def _touches_window(ex: dict, start: datetime, end: datetime) -> bool:
    stamps = [ex.get("entry_time"), ex.get("exit_time")]
    for leg in ex.get("legs") or []:
        if isinstance(leg, dict):
            for t in (leg.get("entry_trade"), leg.get("exit_trade")):
                if isinstance(t, dict):
                    stamps += [t.get("traded_timestamp"), t.get("exchange_timestamp")]
    return any((dt := _parse_ist(x)) is not None and start <= dt < end for x in stamps)


def session_executions(user_id: str, environment: str, live: list[dict]) -> tuple[list[dict], list[dict], datetime, datetime]:
    """(raw executions for the session window, ids that only come from history)."""
    start, end = session_window()
    live_ids = {str(ex.get("_id") or ex.get("id") or "") for ex in live}
    out = [ex for ex in live
           if ex.get("active_on_server") or _touches_window(ex, start, end)]
    from_history: list[dict] = []
    cutoff = (datetime.now(_IST) - timedelta(days=HISTORY_KEEP_DAYS)).isoformat()
    for doc in _history_coll().find({"user_id": user_id, "environment": environment, "last_seen": {"$gte": cutoff}}):
        ex = doc.get("execution") or {}
        if doc.get("execution_id") in live_ids or not _touches_window(ex, start, end):
            continue
        # gone from AlgoTest: whatever it last showed is final (not "running")
        ex = {**ex, "active_on_server": False}
        from_history.append(ex)
    return out + from_history, from_history, start, end


def _archive_coll():
    return get_mongo().raw[ARCHIVE_COLLECTION]


def archived_ids(user_id: str, environment: str) -> set[str]:
    ck = (user_id, environment)
    if ck not in _archived:
        _archived[ck] = {d["execution_id"] for d in _archive_coll().find(
            {"user_id": user_id, "environment": environment}, {"execution_id": 1})}
    return _archived[ck]


def without_archived(user_id: str, environment: str, views: list[dict]) -> list[dict]:
    ids = archived_ids(user_id, environment)
    return [v for v in views if v["id"] not in ids] if ids else views


def archive(user_id: str, environment: str, views: list[dict], execution_ids: list[str]) -> tuple[list[str], list[str]]:
    """Archive closed strategies only — anything still running on AlgoTest
    (active, or with an open leg) is skipped. Returns (archived, skipped)."""
    by_id = {v["id"]: v for v in views}
    done, skipped = [], []
    for ex_id in dict.fromkeys(execution_ids):
        v = by_id.get(ex_id)
        if v is not None and (v["active_on_server"] or v["is_open"]):
            skipped.append(ex_id)
            continue
        _archive_coll().replace_one({"_id": f"{user_id}:{environment}:{ex_id}"}, {
            "_id": f"{user_id}:{environment}:{ex_id}", "user_id": user_id, "environment": environment,
            "execution_id": ex_id, "name": (v or {}).get("name", ""), "group_name": (v or {}).get("group_name", ""),
            "broker_name": (v or {}).get("broker_name", ""), "mtm_at_archive": (v or {}).get("mtm"),
            "archived_at": _now_iso(),
        }, upsert=True)
        done.append(ex_id)
    _archived.pop((user_id, environment), None)
    _snapshot_saved_at.pop((user_id, environment), None)   # rewrite snapshot without them
    return done, skipped


def unarchive(user_id: str, environment: str, execution_ids: list[str]) -> int:
    r = _archive_coll().delete_many({"user_id": user_id, "environment": environment, "execution_id": {"$in": execution_ids}})
    _archived.pop((user_id, environment), None)
    _snapshot_saved_at.pop((user_id, environment), None)
    return r.deleted_count


def archived_list(user_id: str, environment: str) -> list[dict]:
    return [{k: d.get(k) for k in ("execution_id", "name", "group_name", "broker_name", "mtm_at_archive", "archived_at")}
            for d in _archive_coll().find({"user_id": user_id, "environment": environment}).sort("archived_at", -1).limit(500)]


def _positions_coll():
    return get_mongo().raw[POSITIONS_COLLECTION]


def seed_cache_from_db() -> int:
    """After a restart: last stored AlgoTest positions per user+env go back
    into the cache (marked stale, ts=0) so pages show data immediately and
    the loop refetches before acting on it."""
    n = 0
    for doc in _positions_coll().find({}, {"user_id": 1, "environment": 1, "executions": 1, "fetched_at": 1}):
        ck = (doc.get("user_id"), doc.get("environment"))
        if ck[0] and ck[1] and ck not in _cache:
            _cache[ck] = {"ts": 0.0, "fetched_at": doc.get("fetched_at"), "executions": doc.get("executions") or [],
                          "error": "", "attempt_ts": 0.0}
            n += 1
    return n


def _save_snapshot(user_id: str, environment: str, entry: dict, views: list[dict]) -> None:
    _positions_coll().replace_one({"_id": f"{user_id}:{environment}"}, {
        "_id": f"{user_id}:{environment}",
        "user_id": user_id,
        "environment": environment,
        "fetched_at": entry.get("fetched_at"),       # when AlgoTest was last read
        "computed_at": _now_iso(),                   # when MTM below was computed
        "total_mtm": round(sum(v["mtm"] for v in views), 2),
        "open_positions": sum(1 for v in views if v["is_open"]),
        "executions": entry.get("executions") or [],  # raw AlgoTest docs
        "views": views,                              # backend-computed per strategy/leg MTM
        "last_error": entry.get("error", ""),
    }, upsert=True)


def _session_users() -> list[str]:
    """Users with an AlgoTest session (cookies or saved login) — polled even
    with no armed rule and no page open."""
    if time.monotonic() - _sessions["ts"] > SESSIONS_REFRESH_SECONDS:
        try:
            docs = algotest_client.get_mongo().raw[algotest_client.COLLECTION].find(
                {"$or": [{"cookies": {"$exists": True, "$ne": ""}}, {"password": {"$exists": True, "$ne": ""}}]}, {"_id": 1})
            _sessions["users"] = [str(d["_id"]) for d in docs]
        except Exception:
            log.exception("[algotest risk] session list failed")
        _sessions["ts"] = time.monotonic()
    return _sessions["users"]


def compute_lock_state(rule: dict, mtm: float) -> Optional[dict]:
    """Live lock/trail state of an armed rule (not its config), same step
    maths as risk/evaluator.py — stored on the rule so every viewer shows
    the same thing:
      locked   : profit locked now (floor) + next trail step
      waiting  : lock not reached yet, progress towards the lock point
      trail-sl : (Trail SL without lock) the stop loss as currently trailed"""
    st = rule.get("settings") or {}
    lock = st.get("LockAndTrail") or {}
    trail = st.get("OverallTrailSL") or {}
    every, by = _f(trail.get("InstrumentMove")), _f(trail.get("StopLossMove"))
    peak = _f(rule.get("peak_pnl"))
    if _f(lock.get("InstrumentMove")) > 0:
        activation = _f(lock.get("InstrumentMove"))
        if rule.get("trailing_activated"):
            out = {"kind": "locked", "amount": round(_f(rule.get("current_floor")), 2), "peak": round(peak, 2)}
            if every > 0 and by > 0:
                steps = int(max(0.0, peak - activation) // every)
                out["next_at"] = round(activation + (steps + 1) * every, 2)
                out["next_value"] = round(_f(rule.get("current_floor")) + by, 2)
            return out
        return {"kind": "waiting", "amount": round(activation, 2), "peak": round(peak, 2),
                "progress_pct": round(max(0.0, min(100.0, mtm / activation * 100)), 1) if activation else 0.0}
    sl = _f(st.get("StopLoss"))
    if every > 0 and sl > 0:
        cur = sl - int(max(0.0, peak) // every) * by
        return {"kind": "trail-sl", "amount": round(-cur, 2), "peak": round(peak, 2),
                "next_at": round((int(max(0.0, peak) // every) + 1) * every, 2), "next_value": round(-(cur - by), 2)}
    return None


def _in_scope(view: dict, scope: str, target_id: str) -> bool:
    if scope == "all":
        return True
    if scope == "broker":
        return view["broker_id"] == target_id
    if scope == "group":
        return view["group_id"] == target_id
    return view["id"] == target_id


# ── rules ──────────────────────────────────────────────────────────────

def _public(rule: dict) -> dict:
    return {k: v for k, v in rule.items() if k not in ("_id", "last_attempt_ts")} | {"key": rule["_id"]}



def load_active() -> int:
    try:
        seeded = seed_cache_from_db()
        if seeded:
            log.info("[algotest risk] seeded %d position snapshot(s) from Mongo", seeded)
    except Exception:
        log.exception("[algotest risk] snapshot seed failed")
    _risks.clear()
    for doc in _coll().find({"status": {"$in": ["ACTIVE", "SQUARING"]}, "scope": {"$in": list(SCOPES)}}):
        if doc.get("status") == "SQUARING":
            doc["status"] = "ACTIVE"     # restart mid-square-off: re-check, retry if still open
        _risks[doc["_id"]] = doc
    return len(_risks)


def rules_for(user_id: str, environment: str) -> dict[str, dict]:
    """{"<scope>:<target_id>": rule} — ACTIVE plus today's HIT/FAILED so the
    page can show what fired."""
    out: dict[str, dict] = {}
    today = datetime.now(timezone.utc).date().isoformat()
    for doc in _coll().find({"user_id": user_id, "environment": environment, "scope": {"$in": list(SCOPES)}}):
        live = _risks.get(doc["_id"], doc)
        if live.get("status") in ("ACTIVE", "SQUARING") or str(live.get("updated_at", ""))[:10] >= today:
            out[f"{live['scope']}:{live['target_id']}"] = _public(live)
    return out


def save_rule(user_id: str, environment: str, scope: str, target_id: str, name: str, settings: dict) -> dict:
    if scope not in SCOPES:
        raise ValueError(f"scope must be one of {SCOPES}")
    if scope == "all":
        target_id = "all"
    cfg = risk_config(settings)
    if not cfg.stop_loss_enabled and not cfg.target_enabled and cfg.trailing_mode == TrailingMode.NONE:
        raise ValueError("Set at least one of StopLoss / Target / LockAndTrail")
    key = rule_key(user_id, environment, scope, target_id)
    existing = _risks.get(key) or _coll().find_one({"_id": key}) or {}
    keep_state = existing.get("status") == "ACTIVE"
    rule = {
        "_id": key,
        "user_id": user_id,
        "environment": environment,
        "scope": scope,
        "target_id": target_id,
        "name": name,
        "settings": {k: settings.get(k) for k in ("StopLoss", "Target", "LockAndTrail", "OverallTrailSL")},
        "status": "ACTIVE",
        # editing an armed rule keeps its peak/floor (floor never moves back);
        # re-arming a hit/disabled one starts fresh
        "peak_pnl": existing.get("peak_pnl", 0.0) if keep_state else 0.0,
        "current_floor": existing.get("current_floor", 0.0) if keep_state else 0.0,
        "trailing_activated": existing.get("trailing_activated", False) if keep_state else False,
        "last_mtm": existing.get("last_mtm") if keep_state else None,
        "square_off_attempts": 0,
        "last_error": "",
        "hit": None,
        "created_at": existing.get("created_at") or _now_iso(),
        "updated_at": _now_iso(),
    }
    _coll().replace_one({"_id": key}, rule, upsert=True)
    _risks[key] = rule
    if not keep_state:
        _peak_windows.pop(key, None)
    return _public(rule)


def disable_rule(user_id: str, environment: str, scope: str, target_id: str) -> Optional[dict]:
    key = rule_key(user_id, environment, scope, "all" if scope == "all" else target_id)
    _risks.pop(key, None)
    _peak_windows.pop(key, None)
    _coll().update_one({"_id": key, "user_id": user_id}, {"$set": {"status": "DISABLED", "updated_at": _now_iso()}})
    doc = _coll().find_one({"_id": key})
    return _public(doc) if doc else None


def _persist(rule: dict, fields: list[str]) -> None:
    rule["updated_at"] = _now_iso()
    _coll().update_one({"_id": rule["_id"]}, {"$set": {f: rule.get(f) for f in fields + ["updated_at"]}})


# Every AlgoTest alert goes to this account's Telegram (same user as the
# Dhan TOTP login alerts), whichever app user armed the rule.
ALGOTEST_NOTIFY_MOBILE = "7667662644"
_ALERT_PREFIX = "[Algo Trade 2.0 · AlgoTest]"


def _notify(event_type: str, lines: list[str], ref: str) -> None:
    """Our own custom alert, same channel + format as Algo Trade 2.0's live
    alerts (orders/live_executor.py _telegram_notify): notify_user_for with
    category "algo", "[Algo Trade 2.0] …" headline, details on following
    lines. ref goes in the dedup key (shown as trade_id=…) so two different
    rules firing inside the notifier's 45s dedup window both get through."""
    try:
        from features.telegram_notifier import notify_user_for  # type: ignore
        user_doc = get_mongo().raw["user_details"].find_one({"mobile": ALGOTEST_NOTIFY_MOBILE})
        message = "\n".join([f"{_ALERT_PREFIX} {lines[0]}", *lines[1:]])
        sent, _ = notify_user_for(user_doc or ALGOTEST_NOTIFY_MOBILE, event_type, message,
                                  context={"trade_id": ref}, category="algo")
        if not sent:
            log.warning("[algotest risk] telegram not sent event=%s (notifications off / no chat)", event_type)
    except Exception:
        log.exception("[algotest risk] telegram notify failed")


def _scope_line(rule: dict) -> str:
    env = "Live" if rule["environment"] == "live" else "Forward test"
    name = rule.get("name") or rule["target_id"]
    return {
        "all": f"Level: Overall — all brokers ({env})",
        "broker": f"Level: Broker \"{name}\" ({env})",
        "group": f"Level: Portfolio \"{name}\" ({env})",
        "strategy": f"Level: Strategy \"{name}\" ({env})",
    }[rule["scope"]]


def _ref(rule: dict) -> str:
    return f"{rule['environment']}:{rule['scope']}:{rule.get('name') or rule['target_id']}"


def _hit_event(rule: dict, decision: RiskDecision, threshold: float) -> tuple[str, str]:
    """(event_type, headline word) — SL / Target / Lock / Trail SL."""
    cfg = risk_config(rule["settings"])
    if decision == RiskDecision.TARGET_HIT:
        return "ALGOTEST_TARGET_HIT", "Target hit"
    if decision == RiskDecision.TRAILING_HIT:
        return "ALGOTEST_TRAIL_SL_HIT", "Trail SL hit"
    if decision == RiskDecision.LOCK_HIT:
        if cfg.trailing_mode == TrailingMode.LOCK_AND_TRAIL and threshold > cfg.lock_profit:
            return "ALGOTEST_TRAIL_SL_HIT", "Trail SL hit (locked profit trailed)"
        return "ALGOTEST_LOCK_HIT", "Lock profit hit"
    # STOP_LOSS_HIT: tightened by OverallTrailSL = trail SL
    if cfg.stop_loss_trail_every > 0 and abs(threshold) < cfg.stop_loss_amount:
        return "ALGOTEST_TRAIL_SL_HIT", "Trail SL hit"
    return "ALGOTEST_SL_HIT", "Stop loss hit"


def _names(ids: list[str], names: dict[str, str]) -> str:
    return ", ".join(names.get(i, i) for i in ids)


# ── square off ─────────────────────────────────────────────────────────

async def square_off_many(user_id: str, execution_ids: list[str]) -> tuple[list[str], dict[str, str]]:
    ok: list[str] = []
    failed: dict[str, str] = {}
    for ex_id in execution_ids:
        try:
            await algotest_client.square_off(user_id, ex_id)
            ok.append(ex_id)
        except algotest_client.AlgoTestError as exc:
            failed[ex_id] = str(exc)
    return ok, failed


def _already_closed(view: Optional[dict], require_open_legs: bool) -> bool:
    if view is None:                       # no longer listed by AlgoTest
        return True
    if view["status"] in TERMINAL_STATUSES or not view["active_on_server"]:
        return True
    return require_open_legs and not view["is_open"]


async def filter_still_open(user_id: str, environment: str, execution_ids: list[str],
                            require_open_legs: bool = True) -> tuple[list[str], list[str], bool]:
    """Fresh AlgoTest positions fetch right before a square-off, so we never
    fire square-off at a strategy AlgoTest already squared off (its own SL /
    exit time / manual exit since our last 30s poll).
    Returns (still_open, already_closed, checked). If the fresh fetch fails,
    checked=False and everything is treated as still open — better an extra
    square-off call than leaving a hit position running."""
    entry = await get_executions(user_id, environment, max_age=0.0)
    if entry.get("error"):
        log.warning("[algotest risk] pre-square-off check failed, squaring off all %d: %s", len(execution_ids), entry["error"])
        return list(execution_ids), [], False
    views = {v["id"]: v for v in (execution_view(ex, environment) for ex in entry.get("executions", []))}
    still, closed = [], []
    for ex_id in execution_ids:
        (closed if _already_closed(views.get(ex_id), require_open_legs) else still).append(ex_id)
    if closed:
        log.info("[algotest risk] already squared off on AlgoTest, skipping: %s", closed)
    return still, closed, True


def invalidate(user_id: str, environment: str) -> None:
    _cache.pop((user_id, environment), None)


async def _square_off(rule: dict, open_views: list[dict], decision: RiskDecision, mtm: float, threshold: float) -> None:
    open_ids = [v["id"] for v in open_views]
    names = {v["id"]: v["name"] for v in open_views}
    event, headline = _hit_event(rule, decision, threshold)
    figures = f"MTM: ₹{mtm:,.2f} | Trigger: ₹{threshold:,.2f} | Peak: ₹{_f(rule.get('peak_pnl')):,.2f}"
    rule["status"] = "SQUARING"
    rule["square_off_attempts"] = int(rule.get("square_off_attempts") or 0) + 1
    rule["last_attempt_ts"] = time.monotonic()

    still_open, already, _checked = await filter_still_open(rule["user_id"], rule["environment"], open_ids)
    if not still_open:
        # everything this rule covers was already squared off on AlgoTest's
        # side — no API call needed
        rule["status"] = "CLOSED"
        rule["hit"] = {"decision": decision.value, "mtm": round(mtm, 2), "threshold": round(threshold, 2),
                       "at": _now_iso(), "squared_off": [], "already_squared_off": already}
        _risks.pop(rule["_id"], None)
        _persist(rule, ["status", "square_off_attempts", "hit"])
        log.info("[algotest risk] %s hit %s but all %d already squared off on AlgoTest — no call", rule["_id"], decision.value, len(already))
        _notify(event, [f"{headline} — already squared off on AlgoTest, no action needed", _scope_line(rule), figures,
                        f"Already squared off: {_names(already, names)}"], _ref(rule))
        return

    ok, failed = await square_off_many(rule["user_id"], still_open)
    invalidate(rule["user_id"], rule["environment"])

    if failed:
        err = "; ".join(f"{k}: {v}" for k, v in failed.items())[:500]
        rule["last_error"] = err
        if rule["square_off_attempts"] >= MAX_SQUARE_OFF_ATTEMPTS:
            rule["status"] = "FAILED"
            _risks.pop(rule["_id"], None)
            _notify("ALGOTEST_SQUARE_OFF_FAILED", [
                f"🚨 {headline} but square-off FAILED after {rule['square_off_attempts']} tries — positions STILL OPEN",
                _scope_line(rule), figures,
                f"Still open: {_names(list(failed), names)}",
                *( [f"Squared off: {_names(ok, names)}"] if ok else [] ),
                "ACTION NEEDED: square off manually on AlgoTest now!",
                f"Error: {err[:300]}",
            ], _ref(rule))
        else:
            rule["status"] = "ACTIVE"      # retried on a later tick (only what's still open)
        log.warning("[algotest risk] square-off partial/failed %s attempt=%s: %s", rule["_id"], rule["square_off_attempts"], err)
        _persist(rule, ["status", "square_off_attempts", "last_error"])
        return

    rule["status"] = "HIT"
    rule["hit"] = {"decision": decision.value, "mtm": round(mtm, 2), "threshold": round(threshold, 2),
                   "at": _now_iso(), "squared_off": ok, "already_squared_off": already}
    _risks.pop(rule["_id"], None)
    _persist(rule, ["status", "square_off_attempts", "hit"])
    log.info("[algotest risk] %s hit %s mtm=%.2f threshold=%.2f -> squared off %s", rule["_id"], decision.value, mtm, threshold, ok)
    _notify(event, [
        f"{headline} — squared off on AlgoTest",
        _scope_line(rule), figures,
        f"Squared off: {_names(ok, names)}",
        *( [f"Already squared off: {_names(already, names)}"] if already else [] ),
    ], _ref(rule))


async def _evaluate(rule: dict, views: list[dict], window_start: Optional[datetime] = None) -> None:
    if rule.get("status") != "ACTIVE":
        return
    # new session day (5:30 PM IST): MTM restarts from the new window, so the
    # trail peak / floor of the previous session no longer applies
    ws = window_start.isoformat() if window_start else ""
    if ws and rule.get("window_start") not in (None, ws):
        rule["peak_pnl"], rule["current_floor"], rule["trailing_activated"] = 0.0, 0.0, False
        _persist(rule, ["peak_pnl", "current_floor", "trailing_activated"])
        _peak_windows.pop(rule["_id"], None)
    if ws and rule.get("window_start") != ws:
        rule["window_start"] = ws
        _persist(rule, ["window_start"])
    if rule.get("square_off_attempts") and time.monotonic() - rule.get("last_attempt_ts", 0) < RETRY_SQUARE_OFF_SECONDS:
        return
    scoped = [v for v in views if _in_scope(v, rule["scope"], rule["target_id"])]
    if not scoped:
        return
    open_views = [v for v in scoped if v["is_open"]]
    if not open_views:
        # Flat right now. All terminal = AlgoTest exited everything itself:
        # nothing left to protect. Otherwise (Live, waiting for entry /
        # re-entry) keep the rule armed.
        if all(v["status"] in TERMINAL_STATUSES for v in scoped):
            rule["status"] = "CLOSED"
            rule["last_mtm"] = round(sum(v["mtm"] for v in scoped), 2)
            _risks.pop(rule["_id"], None)
            _persist(rule, ["status", "last_mtm"])
        return
    if not all(v["fully_priced"] for v in open_views):
        return

    # realized (already-exited strategies/legs) + unrealized — same "day
    # MTM" FastForward2 shows for a group / the broker row
    mtm = round(sum(v["mtm"] for v in scoped), 2)
    cfg = risk_config(rule["settings"])
    window = _peak_windows.setdefault(rule["_id"], PeakWindow())
    result = evaluate_risk(mtm, cfg, _f(rule.get("peak_pnl")), _f(rule.get("current_floor")),
                           bool(rule.get("trailing_activated")), peak_candidate=window.candidate(mtm))
    changed = (result.new_peak_pnl != rule.get("peak_pnl") or result.new_floor != rule.get("current_floor")
               or result.trailing_activated != rule.get("trailing_activated"))
    rule["peak_pnl"] = result.new_peak_pnl
    rule["current_floor"] = result.new_floor
    rule["trailing_activated"] = result.trailing_activated
    rule["last_mtm"] = mtm
    rule["last_eval_at"] = _now_iso()
    rule["lock_state"] = compute_lock_state(rule, mtm)
    # DB is the source of truth for every viewer: write on any change and
    # at least every STATE_PERSIST_SECONDS (live MTM / progress)
    if changed or time.monotonic() - _state_persisted_at.get(rule["_id"], 0.0) >= STATE_PERSIST_SECONDS:
        _state_persisted_at[rule["_id"]] = time.monotonic()
        _persist(rule, ["peak_pnl", "current_floor", "trailing_activated", "last_mtm", "last_eval_at", "lock_state"])

    if result.decision != RiskDecision.NONE:
        await _square_off(rule, open_views, result.decision, mtm, result.threshold)


async def _tick() -> None:
    by_env: dict[tuple[str, str], list[dict]] = {}
    for user_id in _session_users():
        for env in algotest_client.ENVIRONMENTS:
            by_env.setdefault((user_id, env), [])
    for rule in list(_risks.values()):
        if rule.get("status") == "ACTIVE":
            by_env.setdefault((rule["user_id"], rule["environment"]), []).append(rule)
    for (user_id, env), rules in by_env.items():
        entry = await get_executions(user_id, env)
        if not rules and entry.get("error") and not entry.get("ts"):
            continue
        env_label = "Live" if env == "live" else "Forward test"
        # AlgoTest unreachable / session dead (auto re-login included): after
        # MAX_FETCH_FAILURES consecutive failures tell the user once, loudly
        if (rules and entry.get("error") and _fetch_failures.get((user_id, env), 0) >= MAX_FETCH_FAILURES
                and (user_id, env) not in _outage_alerted):
            _outage_alerted.add((user_id, env))
            log.error("[algotest risk] positions fetch failing %s/%s: %s", user_id, env, entry["error"])
            _notify("ALGOTEST_MONITOR_DOWN", [
                f"⚠️ {env_label}: AlgoTest positions fetch FAILED {_fetch_failures[(user_id, env)]} times in a row",
                f"SL / Trail SL for {len(rules)} armed rule(s) "
                f"{'is PAUSED' if not entry.get('ts') else f'pauses in ~{int(STALE_POSITIONS_SECONDS)}s'}",
                "ACTION NEEDED: re-login on the AlgoTest Positions page and watch your open positions on AlgoTest directly.",
                f"Error: {entry['error'][:200]}",
            ], f"{env}:monitor")
        stale = not entry.get("ts") or time.monotonic() - entry["ts"] > STALE_POSITIONS_SECONDS
        if stale:
            continue
        if not entry.get("error") and (user_id, env) in _outage_alerted:
            _outage_alerted.discard((user_id, env))
            _notify("ALGOTEST_MONITOR_UP", [f"✅ {env_label}: AlgoTest positions fetch OK again — SL / Trail SL monitoring resumed"],
                    f"{env}:monitor")
        # Risk MTM = the whole session (5:30 PM -> 5:30 PM IST) including
        # strategies AlgoTest already dropped from its list after midnight —
        # otherwise their realized loss vanishes and SL / trail SL never fires.
        try:
            session_raw, _hist, w_start, _w_end = session_executions(user_id, env, entry["executions"])
        except Exception:
            log.exception("[algotest risk] session merge failed %s/%s, using AlgoTest list only", user_id, env)
            session_raw, w_start = entry["executions"], None
        views = without_archived(user_id, env, [execution_view(ex, env) for ex in session_raw])
        if time.monotonic() - _snapshot_saved_at.get((user_id, env), 0.0) >= POSITIONS_POLL_SECONDS:
            _snapshot_saved_at[(user_id, env)] = time.monotonic()
            try:
                _save_snapshot(user_id, env, entry, views)
            except Exception:
                log.exception("[algotest risk] snapshot save failed %s/%s", user_id, env)
        for rule in rules:
            try:
                await _evaluate(rule, views, w_start)
            except Exception:
                log.exception("[algotest risk] evaluate failed %s", rule.get("_id"))


async def risk_loop() -> None:
    log.info("[algotest risk] loop started, %d armed rules", len(_risks))
    while True:
        try:
            await _tick()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("[algotest risk] tick failed")
        await asyncio.sleep(LOOP_SECONDS)
