"""
routers/crypto_backtest.py
──────────────────────────
Stored AlgoTest crypto portfolio backtest, for algo-admin's Crypto → Strategy Backtest
page (CryptoBacktest.tsx) and Crypto → Backtest Upload page (CryptoBacktestUpload.tsx).

Every day the team downloads the AlgoTest backtest response
(GET api.algotest.in/backtest_portfolio/<id>) and uploads it here. The upload is
merged into Mongo: trades already stored are skipped, only new ones (the days after
the last stored date) are added — so re-uploading the same or a longer file is safe.

Three separate datasets, picked with ?source= : "own" (default, our strategies),
"old" (our previous strategy set) and "cryptox" (the AlgoTest CryptoX portfolio).
Each has its own trades, config and sync.

  GET  /crypto/backtest/data?start_date=YYYY-MM-DD&end_date=YYYY-MM-DD&source=own|old|cryptox
                                 → { status, results:[{item_id, status, results:{trade_wise_results}}],
                                     config:{name, usd_inr_rate, items}, first_date, last_date,
                                     start_date, end_date }
                                   start/end (optional, inclusive) filter trades by ENTRY date;
                                   first/last_date are always the full stored range;
                                   include_trades=false → strategy list only (empty trade lists)
                                   (same shape as the AlgoTest response the page already parses)
  GET  /crypto/backtest/status   → date range, counts, recent uploads
  POST /crypto/backtest/upload   multipart `file` (AlgoTest JSON), form `mode` = append | replace
  GET  /crypto/backtest/sync     AlgoTest auto-sync settings + last run (sub-admin)
  PUT  /crypto/backtest/sync/config  {portfolio_id, enabled, run_at:"HH:MM" IST}
  POST /crypto/backtest/sync/run      start a sync now (background) {start_date?, end_date?}
  PUT  /crypto/backtest/config   portfolio settings {name, usd_inr_rate, items:[{item_id,name,ticker,checked,multiplier,weekdays}]}

Collections
  crypto_backtest_trades   one doc per trade:
                           {item_id, entry_date:int YYYYMMDD, entry_secs:int, exit_date:int,
                            trade:[...raw AlgoTest row...], uploaded_at}
                           unique (item_id, entry_date, entry_secs) → idempotent merges
  crypto_backtest_config   {_id:"default", name, usd_inr_rate, items:[...]}
  crypto_backtest_uploads  upload log {filename, mode, added, skipped, dates_added, ...}

Visibility (enforced here, never trusted to the frontend):
  sub-admin (role "subadmin") or admin → real strategy names, AlgoTest item_ids,
      portfolio name, upload history; may upload and edit config.
  everyone else → strategies arrive already anonymised as "Strategy 1", "Strategy 2" …
      with ids "s1", "s2" … (same order as the sub-admin sees), portfolio name hidden,
      no upload history; upload / config are refused (403).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from pydantic import BaseModel
from pymongo import ASCENDING, UpdateOne
from pymongo.errors import BulkWriteError

from shared.auth.dependency import get_current_user
from shared.db.mongo import get_mongo
from shared.logging.logger import get_logger

log = get_logger(__name__)

router = APIRouter(prefix="/crypto/backtest", tags=["crypto-backtest"])

TRADES = "crypto_backtest_trades"
CONFIG = "crypto_backtest_config"
UPLOADS = "crypto_backtest_uploads"
CONFIG_ID = "default"
# source → (trades collection, config doc id, upload log collection)
SOURCES = {
    "own": (TRADES, CONFIG_ID, UPLOADS),
    "old": ("crypto_old_backtest_trades", "old", "crypto_old_backtest_uploads"),
    "new": ("crypto_new_backtest_trades", "new", "crypto_new_backtest_uploads"),
    "cryptox": ("crypto_x_backtest_trades", "cryptox", "crypto_x_backtest_uploads"),
    "old2": ("crypto_old2_backtest_trades", "old2", "crypto_old2_backtest_uploads"),  # the FinEdge set before final-btc-top-performance-all-day
    "acomb": ("crypto_acomb_backtest_trades", "acomb", "crypto_acomb_backtest_uploads"),  # 2nd portfolio of AlgoTest combined
}
SOURCE_QUERY = Query("own", pattern="^(own|old|old2|new|cryptox|acomb)$")
MAX_UPLOAD_BYTES = 64 * 1024 * 1024

_indexes_ready = False


def _db():
    global _indexes_ready
    db = get_mongo().raw
    if not _indexes_ready:
        for trades, _cfg_id, uploads in SOURCES.values():
            db[trades].create_index(
                [("item_id", ASCENDING), ("entry_date", ASCENDING), ("entry_secs", ASCENDING)],
                unique=True,
                name="trade_key",
            )
            db[trades].create_index([("entry_date", ASCENDING)], name="entry_date")
            db[uploads].create_index([("uploaded_at", ASCENDING)], name="uploaded_at")
        _indexes_ready = True
    return db


def _can_see_details(user: dict) -> bool:
    """Sub-admins (and admins) see real strategy names / ids; others get them masked."""
    return str(user.get("role") or "") == "subadmin" or bool(user.get("is_admin"))


def _require_subadmin(user: dict = Depends(get_current_user)) -> dict:
    if not _can_see_details(user):
        raise HTTPException(status_code=403, detail="Only sub-admins can manage the crypto backtest")
    return user


def _iso(d: Optional[int]) -> Optional[str]:
    if not d:
        return None
    s = str(int(d))
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}"


# ── parsing ────────────────────────────────────────────────────────────────────
def _valid_trade(row: Any) -> bool:
    # [entryDate, entrySecs, entrySpot, exitDate, exitSecs, exitSpot, legs[]]
    return (
        isinstance(row, list)
        and len(row) >= 7
        and isinstance(row[0], (int, float))
        and isinstance(row[1], (int, float))
        and isinstance(row[3], (int, float))
        and isinstance(row[6], list)
    )


def parse_algotest_response(payload: Any) -> dict[str, list[list]]:
    """AlgoTest backtest_portfolio response → {item_id: [trade rows]}.
    Raises ValueError with a human message when the file isn't that shape."""
    if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
        raise ValueError("Not an AlgoTest backtest response: expected a top-level `results` list")
    out: dict[str, list[list]] = {}
    for item in payload["results"]:
        if not isinstance(item, dict):
            continue
        item_id = str(item.get("item_id") or "")
        if not item_id:
            continue
        if item.get("status") not in (None, "completed"):
            continue
        rows = ((item.get("results") or {}).get("trade_wise_results")) or []
        out[item_id] = [r for r in rows if _valid_trade(r)]
    if not out:
        raise ValueError("The file has no completed strategy results")
    return out


# ── merge ──────────────────────────────────────────────────────────────────────
def _last_date(db, source: str = "own") -> Optional[int]:
    doc = db[SOURCES[source][0]].find_one({}, {"entry_date": 1}, sort=[("entry_date", -1)])
    return int(doc["entry_date"]) if doc else None


def _synced_date(db, source: str = "own") -> Optional[str]:
    """The day the last successful sync covered (usually today). It can be later than the last trade date: AlgoTest
    returns no trades for a day that has none yet (or that a dataset's strategies skip)."""
    from services.crypto_backtest_sync import SYNCS

    doc = db[CONFIG].find_one({"_id": SYNCS[source][0]}, {"last_sync_date": 1, "last_status": 1}) or {}
    return doc.get("last_sync_date") if doc.get("last_status") == "success" else None


def _first_date(db, source: str = "own") -> Optional[int]:
    doc = db[SOURCES[source][0]].find_one({}, {"entry_date": 1}, sort=[("entry_date", 1)])
    return int(doc["entry_date"]) if doc else None


def _guess_ticker(rows: list[list]) -> str:
    """BTC / ETH from the entry spot of the first trade (BTC trades far above 20,000)."""
    try:
        return "BTCUSD" if float(rows[0][2]) > 20000 else "ETHUSD"
    except (IndexError, TypeError, ValueError):
        return ""


def ingest(db, by_item: dict[str, list[list]], *, mode: str = "append", filename: str = "", user: Optional[dict] = None, source: str = "own",
           date_range: Optional[tuple[int, int]] = None) -> dict:
    """date_range=(start, end) as YYYYMMDD, used with mode="range" (manual sync): stored trades
    entered in that range are replaced by the new ones; trades outside it are kept.

    Merge parsed trades into Mongo. append: insert only trades not already stored
    (unique key), so days after the last stored date get added. replace: wipe and reload."""
    if mode not in ("append", "replace", "range"):
        raise ValueError("mode must be append, replace or range")
    if mode == "range":
        if not date_range:
            raise ValueError("date_range is required")
        start, end = date_range
        by_item = {i: [t for t in rows if start <= int(t[0]) <= end] for i, rows in by_item.items()}
        if not any(by_item.values()):
            raise ValueError("No trades came back for these dates, so the stored data was left as it is")
    trades_coll, config_id, uploads_coll = SOURCES[source]
    now = datetime.now(timezone.utc)
    last_before = _last_date(db, source)

    if mode == "replace":
        db[trades_coll].delete_many({})

    ops = []
    for item_id, rows in by_item.items():
        for r in rows:
            key = {"item_id": item_id, "entry_date": int(r[0]), "entry_secs": int(r[1])}
            doc = {**key, "exit_date": int(r[3]), "trade": r, "uploaded_at": now}
            # range mode overwrites a stored trade; append leaves it untouched
            ops.append(UpdateOne(key, {"$set" if mode == "range" else "$setOnInsert": doc}, upsert=True))
    added = 0
    added_dates: dict[int, int] = {}
    if ops:
        try:
            res = db[trades_coll].bulk_write(ops, ordered=False)
            added = int(res.upserted_count)
            upserted_ids = list((res.upserted_ids or {}).values())
        except BulkWriteError as exc:  # concurrent upload racing the same keys
            if mode == "range":
                raise  # don't delete anything after a partial write
            added = int(exc.details.get("nUpserted", 0))
            upserted_ids = [u["_id"] for u in exc.details.get("upserted", [])]
        if upserted_ids:
            for doc in db[trades_coll].find({"_id": {"$in": upserted_ids}}, {"entry_date": 1}):
                d = int(doc["entry_date"])
                added_dates[d] = added_dates.get(d, 0) + 1

    removed = 0
    if mode == "range":
        # written first, deleted second, so the page never sees an empty range:
        # whatever is in the range and wasn't just written no longer exists in the strategy
        removed = db[trades_coll].delete_many(
            {"entry_date": {"$gte": date_range[0], "$lte": date_range[1]}, "uploaded_at": {"$lt": now}}
        ).deleted_count

    # make sure every uploaded strategy has a config entry (defaults: on, 1×, every day)
    cfg = db[CONFIG].find_one({"_id": config_id}) or {"_id": config_id, "name": "", "usd_inr_rate": 85, "items": []}
    known = {str(i.get("item_id")) for i in cfg.get("items", [])}
    new_items = [
        {
            "item_id": iid,
            # CryptoX doesn't expose strategy names → numbered, ticker read off the spot price
            "name": f"CryptoX {len(known) + n}" if source == "cryptox" else iid,
            "ticker": _guess_ticker(by_item[iid]) if source == "cryptox" else "",
            "checked": True,
            "multiplier": 1,
            "weekdays": {d: True for d in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")},
        }
        for n, iid in enumerate((i for i in by_item if i not in known), start=1)
    ]
    if new_items:
        cfg["items"] = list(cfg.get("items", [])) + new_items
        db[CONFIG].replace_one({"_id": config_id}, cfg, upsert=True)

    total_rows = sum(len(v) for v in by_item.values())
    summary = {
        "mode": mode,
        "filename": filename,
        "strategies": len(by_item),
        "rows_in_file": total_rows,
        "added": added,
        "skipped": total_rows - added,  # in range mode these were overwritten
        "removed": removed,
        "last_date_before": _iso(last_before),
        "last_date_after": _iso(_last_date(db, source)),
        "dates_added": [{"date": _iso(d), "trades": n} for d, n in sorted(added_dates.items())],
        "new_strategies": [i["item_id"] for i in new_items],
        "uploaded_at": now.isoformat(),
        "uploaded_by": str((user or {}).get("name") or (user or {}).get("mobile") or ""),
    }
    db[uploads_coll].insert_one({**summary, "uploaded_at": now})
    log.info("[crypto backtest] %s %s: +%d trades (skipped %d), last %s → %s",
             mode, filename, added, summary["skipped"], summary["last_date_before"], summary["last_date_after"])
    return summary


# ── routes ─────────────────────────────────────────────────────────────────────
def _parse_day(v: Optional[str], name: str) -> Optional[int]:
    """'YYYY-MM-DD' or 'YYYYMMDD' → int YYYYMMDD (None when empty)."""
    if not v:
        return None
    try:
        return int(datetime.strptime(v.replace("-", ""), "%Y%m%d").strftime("%Y%m%d"))
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{name} must be YYYY-MM-DD")


@router.get("/data")
def get_data(
    start_date: Optional[str] = Query(None, description="inclusive, YYYY-MM-DD (entry date)"),
    end_date: Optional[str] = Query(None, description="inclusive, YYYY-MM-DD (entry date)"),
    include_trades: bool = Query(True, description="false → strategy list + date range only (page load)"),
    source: str = SOURCE_QUERY,
    user: dict = Depends(get_current_user),
) -> dict:
    db = _db()
    trades_coll, config_id, _uploads = SOURCES[source]
    start, end = _parse_day(start_date, "start_date"), _parse_day(end_date, "end_date")
    if start and end and start > end:
        raise HTTPException(status_code=400, detail="start_date is after end_date")
    q: dict[str, Any] = {}
    if start or end:
        q["entry_date"] = {**({"$gte": start} if start else {}), **({"$lte": end} if end else {})}

    by_item: dict[str, list] = {}
    for doc in ([] if not include_trades else db[trades_coll].find(q, {"_id": 0, "item_id": 1, "trade": 1}).sort(
        [("item_id", 1), ("entry_date", 1), ("entry_secs", 1)]
    )):
        by_item.setdefault(doc["item_id"], []).append(doc["trade"])
    cfg = db[CONFIG].find_one({"_id": config_id}, {"_id": 0}) or {"name": "", "usd_inr_rate": 85, "items": []}
    # Strategy list (and "Strategy N" numbering) is built from everything stored, not just
    # the chosen range, so the list and numbering never shift when the dates change.
    # Order: AlgoTest's config order first, then anything else.
    stored = {str(i) for i in db[trades_coll].distinct("item_id")}
    order = [str(i.get("item_id")) for i in cfg.get("items", [])]
    ids = [i for i in order if i in stored] + sorted(i for i in stored if i not in set(order))
    for iid in ids:
        by_item.setdefault(iid, [])
    first, last = _iso(_first_date(db, source)), _iso(_last_date(db, source))
    synced = _synced_date(db, source)
    synced = synced if synced and last and synced > last else last   # the page's date range ends on the synced day
    applied = {"start_date": _iso(start) or first, "end_date": _iso(end) or last}

    if _can_see_details(user):
        return {
            "status": "completed",
            "results": [
                {"item_id": iid, "status": "completed", "results": {"trade_wise_results": by_item[iid]}} for iid in ids
            ],
            "config": cfg,
            "can_manage": True,
            "first_date": first,
            "last_date": last,
            "synced_date": synced,
            **applied,
        }

    # Anonymised: real names / AlgoTest ids never leave the server for these users.
    alias = {iid: f"s{n}" for n, iid in enumerate(ids, start=1)}
    cfg_by_id = {str(i.get("item_id")): i for i in cfg.get("items", [])}
    items = []
    for n, iid in enumerate(ids, start=1):
        c = cfg_by_id.get(iid, {})
        items.append(
            {
                "item_id": alias[iid],
                "name": f"CryptoX {n}" if source == "cryptox" else f"Strategy {n}",
                "ticker": c.get("ticker", ""),
                "checked": c.get("checked", True),
                "multiplier": c.get("multiplier", 1),
                "weekdays": c.get("weekdays", {}),
            }
        )
    return {
        "status": "completed",
        "results": [
            {"item_id": alias[iid], "status": "completed", "results": {"trade_wise_results": by_item[iid]}} for iid in ids
        ],
        "config": {"name": "", "usd_inr_rate": cfg.get("usd_inr_rate", 85), "items": items},
        "can_manage": False,
        "first_date": first,
        "last_date": last,
        "synced_date": synced,
        **applied,
    }


@router.get("/status")
def get_status(user: dict = Depends(get_current_user)) -> dict:
    db = _db()
    manage = _can_see_details(user)
    # upload history carries file names and AlgoTest ids → sub-admins only
    uploads = list(db[UPLOADS].find({}, {"_id": 0}).sort([("uploaded_at", -1)]).limit(30)) if manage else []
    for u in uploads:
        if isinstance(u.get("uploaded_at"), datetime):
            u["uploaded_at"] = u["uploaded_at"].replace(tzinfo=timezone.utc).isoformat()
    return {
        "first_date": _iso(_first_date(db)),
        "last_date": _iso(_last_date(db)),
        "trades": db[TRADES].estimated_document_count(),
        "strategies": len(db[TRADES].distinct("item_id")),
        "can_manage": manage,
        "uploads": uploads,
    }


@router.post("/upload")
async def upload(
    file: UploadFile = File(...),
    mode: str = Form("append"),
    user: dict = Depends(_require_subadmin),
) -> dict:
    raw = await file.read(MAX_UPLOAD_BYTES + 1)
    if len(raw) > MAX_UPLOAD_BYTES:
        raise HTTPException(status_code=413, detail="File is larger than 64 MB")
    try:
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise HTTPException(status_code=400, detail="File is not valid JSON")
    try:
        by_item = parse_algotest_response(payload)
        return ingest(_db(), by_item, mode=mode, filename=file.filename or "", user=user)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


class ConfigItem(BaseModel):
    item_id: str
    name: str = ""
    ticker: str = ""
    checked: bool = True
    multiplier: float = 1
    weekdays: dict[str, bool] = {}


class ConfigBody(BaseModel):
    name: str = ""
    usd_inr_rate: float = 85
    items: list[ConfigItem]


@router.put("/config")
def put_config(body: ConfigBody, user: dict = Depends(_require_subadmin)) -> dict:
    db = _db()
    doc = {"_id": CONFIG_ID, "name": body.name, "usd_inr_rate": body.usd_inr_rate, "items": [i.model_dump() for i in body.items]}
    db[CONFIG].replace_one({"_id": CONFIG_ID}, doc, upsert=True)
    return {"ok": True, "items": len(body.items)}


# ── AlgoTest auto sync (services/crypto_backtest_sync.py) ──────────────────────
class SyncConfigBody(BaseModel):
    portfolio_id: str
    enabled: bool = True
    run_at: str = "22:00"


class SyncRunBody(BaseModel):
    start_date: Optional[str] = None
    end_date: Optional[str] = None


_sync_tasks: set = set()


def _sync_public(s: dict) -> dict:
    return {k: v for k, v in s.items() if k != "session_user_id"}


@router.get("/strategy/{item_id}")
async def get_strategy_config(item_id: str, source: str = SOURCE_QUERY, user: dict = Depends(_require_subadmin)) -> dict:
    """The AlgoTest definition of one strategy of this set (sub-admin only), for the eye icon on the backtest page."""
    from services import algotest_client, crypto_backtest_sync
    cfg = _db()[CONFIG].find_one({"_id": SOURCES[source][1]}, {"items.item_id": 1}) or {}
    if item_id not in {str(i.get("item_id")) for i in cfg.get("items", [])}:
        raise HTTPException(status_code=404, detail="Unknown strategy")
    user_id = crypto_backtest_sync.get_settings(source)["session_user_id"]
    try:
        data = await algotest_client.request(user_id, "GET", f"/strategy/{item_id}", timeout=40)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"AlgoTest: {str(exc)[:200]}")
    if not isinstance(data, dict) or not isinstance(data.get("strategy"), dict):
        raise HTTPException(status_code=502, detail="AlgoTest returned no strategy")
    return {"name": data.get("name") or "", "strategy": data["strategy"]}


@router.delete("/strategy/{item_id}")
def delete_strategy(item_id: str, source: str = SOURCE_QUERY, user: dict = Depends(_require_subadmin)) -> dict:
    """Delete icon: removes the strategy and its stored trades here; AlgoTest Sync takes it out of the portfolio."""
    from services import crypto_backtest_sync
    if not crypto_backtest_sync.delete_item(source, item_id):
        raise HTTPException(status_code=404, detail="Unknown strategy")
    return {"ok": True}


class PushItem(BaseModel):
    item_id: str
    checked: bool = True
    multiplier: float = 1
    weekdays: dict[str, bool] = {}


class PushBody(BaseModel):
    items: list[PushItem]


@router.post("/sync/push")
async def push_sync(body: PushBody, source: str = SOURCE_QUERY, user: dict = Depends(_require_subadmin)) -> dict:
    """AlgoTest Sync button: selections, qty, run days and deletions → the AlgoTest portfolio, then a normal pull sync
    in the background (poll GET /sync)."""
    import asyncio

    from services import crypto_backtest_sync
    if crypto_backtest_sync._run_lock.locked():
        raise HTTPException(status_code=409, detail="A sync is already running")
    rows = [{**i.model_dump(), "multiplier": int(i.multiplier) if float(i.multiplier).is_integer() else i.multiplier} for i in body.items]
    try:
        res = await crypto_backtest_sync.push_portfolio(source, rows)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=502, detail=f"AlgoTest: {str(exc)[:200]}")
    task = asyncio.create_task(crypto_backtest_sync.run_sync(
        trigger=f"push by {user.get('name') or user.get('mobile') or ''}".strip(), source=source, list_only=True))
    _sync_tasks.add(task)
    task.add_done_callback(_sync_tasks.discard)
    return {"started": True, **res}


@router.get("/sync")
def get_sync(source: str = SOURCE_QUERY, user: dict = Depends(_require_subadmin)) -> dict:
    from services import crypto_backtest_sync
    return _sync_public(crypto_backtest_sync.get_settings(source))


@router.put("/sync/config")
def put_sync_config(body: SyncConfigBody, source: str = SOURCE_QUERY, user: dict = Depends(_require_subadmin)) -> dict:
    from services import crypto_backtest_sync
    try:
        return _sync_public(crypto_backtest_sync.save_settings(
            portfolio_id=body.portfolio_id, enabled=body.enabled, run_at=body.run_at, source=source))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


class SyncAllBody(BaseModel):
    start_date: Optional[str] = None  # default: one year back


@router.get("/sync/all")
def get_manual_sync(user: dict = Depends(_require_subadmin)) -> dict:
    from services import crypto_backtest_sync
    return crypto_backtest_sync.manual_state()


@router.post("/sync/all")
async def run_manual_sync(body: Optional[SyncAllBody] = None, user: dict = Depends(_require_subadmin)) -> dict:
    """Manual Sync button: runs the same sync as the daily job for our strategies, the old ones, then CryptoX — strategy
    list from AlgoTest first, then backtests only the days that still need data. With start_date, that span is also
    re-backtested and the stored trades in it replaced (use it after editing a strategy). Runs in the background —
    poll GET /sync/all."""
    from services import crypto_backtest_sync
    start = _iso(_parse_day(body.start_date if body else None, "start_date"))
    if start and start > crypto_backtest_sync.now_ist().strftime("%Y-%m-%d"):
        raise HTTPException(status_code=400, detail="Start date is in the future")
    who = str(user.get("name") or user.get("mobile") or "")
    if not crypto_backtest_sync.start_manual_sync(start, who):
        raise HTTPException(status_code=409, detail="A manual sync is already running")
    return crypto_backtest_sync.manual_state()


@router.post("/sync/run")
async def run_sync_now(body: Optional[SyncRunBody] = None, source: str = SOURCE_QUERY, user: dict = Depends(_require_subadmin)) -> dict:
    """Starts a sync in the background (it can take minutes) — poll GET /sync for the result."""
    import asyncio

    from services import crypto_backtest_sync
    if crypto_backtest_sync._run_lock.locked():  # one AlgoTest backtest at a time, either source
        raise HTTPException(status_code=409, detail="A sync is already running")
    body = body or SyncRunBody()
    start = _iso(_parse_day(body.start_date, "start_date"))
    end = _iso(_parse_day(body.end_date, "end_date"))
    task = asyncio.create_task(crypto_backtest_sync.run_sync(
        trigger=f"manual by {user.get('name') or user.get('mobile') or ''}".strip(), start_date=start, end_date=end,
        source=source))
    _sync_tasks.add(task)
    task.add_done_callback(_sync_tasks.discard)
    return {"started": True}
