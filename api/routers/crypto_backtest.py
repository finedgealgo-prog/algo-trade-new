"""
routers/crypto_backtest.py
──────────────────────────
Stored AlgoTest crypto portfolio backtest, for algo-admin's Crypto → Strategy Backtest
page (CryptoBacktest.tsx) and Crypto → Backtest Upload page (CryptoBacktestUpload.tsx).

Every day the team downloads the AlgoTest backtest response
(GET api.algotest.in/backtest_portfolio/<id>) and uploads it here. The upload is
merged into Mongo: trades already stored are skipped, only new ones (the days after
the last stored date) are added — so re-uploading the same or a longer file is safe.

  GET  /crypto/backtest/data?start_date=YYYY-MM-DD&end_date=YYYY-MM-DD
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
MAX_UPLOAD_BYTES = 64 * 1024 * 1024

_indexes_ready = False


def _db():
    global _indexes_ready
    db = get_mongo().raw
    if not _indexes_ready:
        db[TRADES].create_index(
            [("item_id", ASCENDING), ("entry_date", ASCENDING), ("entry_secs", ASCENDING)],
            unique=True,
            name="trade_key",
        )
        db[TRADES].create_index([("entry_date", ASCENDING)], name="entry_date")
        db[UPLOADS].create_index([("uploaded_at", ASCENDING)], name="uploaded_at")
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
def _last_date(db) -> Optional[int]:
    doc = db[TRADES].find_one({}, {"entry_date": 1}, sort=[("entry_date", -1)])
    return int(doc["entry_date"]) if doc else None


def _first_date(db) -> Optional[int]:
    doc = db[TRADES].find_one({}, {"entry_date": 1}, sort=[("entry_date", 1)])
    return int(doc["entry_date"]) if doc else None


def ingest(db, by_item: dict[str, list[list]], *, mode: str = "append", filename: str = "", user: Optional[dict] = None) -> dict:
    """Merge parsed trades into Mongo. append: insert only trades not already stored
    (unique key), so days after the last stored date get added. replace: wipe and reload."""
    if mode not in ("append", "replace"):
        raise ValueError("mode must be append or replace")
    now = datetime.now(timezone.utc)
    last_before = _last_date(db)

    if mode == "replace":
        db[TRADES].delete_many({})

    ops = []
    for item_id, rows in by_item.items():
        for r in rows:
            key = {"item_id": item_id, "entry_date": int(r[0]), "entry_secs": int(r[1])}
            ops.append(
                UpdateOne(
                    key,
                    {"$setOnInsert": {**key, "exit_date": int(r[3]), "trade": r, "uploaded_at": now}},
                    upsert=True,
                )
            )
    added = 0
    added_dates: dict[int, int] = {}
    if ops:
        try:
            res = db[TRADES].bulk_write(ops, ordered=False)
            added = int(res.upserted_count)
            upserted_ids = list((res.upserted_ids or {}).values())
        except BulkWriteError as exc:  # concurrent upload racing the same keys
            added = int(exc.details.get("nUpserted", 0))
            upserted_ids = [u["_id"] for u in exc.details.get("upserted", [])]
        if upserted_ids:
            for doc in db[TRADES].find({"_id": {"$in": upserted_ids}}, {"entry_date": 1}):
                d = int(doc["entry_date"])
                added_dates[d] = added_dates.get(d, 0) + 1

    # make sure every uploaded strategy has a config entry (defaults: on, 1×, every day)
    cfg = db[CONFIG].find_one({"_id": CONFIG_ID}) or {"_id": CONFIG_ID, "name": "", "usd_inr_rate": 85, "items": []}
    known = {str(i.get("item_id")) for i in cfg.get("items", [])}
    new_items = [
        {
            "item_id": iid,
            "name": iid,
            "ticker": "",
            "checked": True,
            "multiplier": 1,
            "weekdays": {d: True for d in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")},
        }
        for iid in by_item
        if iid not in known
    ]
    if new_items:
        cfg["items"] = list(cfg.get("items", [])) + new_items
        db[CONFIG].replace_one({"_id": CONFIG_ID}, cfg, upsert=True)

    total_rows = sum(len(v) for v in by_item.values())
    summary = {
        "mode": mode,
        "filename": filename,
        "strategies": len(by_item),
        "rows_in_file": total_rows,
        "added": added,
        "skipped": total_rows - added,
        "last_date_before": _iso(last_before),
        "last_date_after": _iso(_last_date(db)),
        "dates_added": [{"date": _iso(d), "trades": n} for d, n in sorted(added_dates.items())],
        "new_strategies": [i["item_id"] for i in new_items],
        "uploaded_at": now.isoformat(),
        "uploaded_by": str((user or {}).get("name") or (user or {}).get("mobile") or ""),
    }
    db[UPLOADS].insert_one({**summary, "uploaded_at": now})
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
    user: dict = Depends(get_current_user),
) -> dict:
    db = _db()
    start, end = _parse_day(start_date, "start_date"), _parse_day(end_date, "end_date")
    if start and end and start > end:
        raise HTTPException(status_code=400, detail="start_date is after end_date")
    q: dict[str, Any] = {}
    if start or end:
        q["entry_date"] = {**({"$gte": start} if start else {}), **({"$lte": end} if end else {})}

    by_item: dict[str, list] = {}
    for doc in ([] if not include_trades else db[TRADES].find(q, {"_id": 0, "item_id": 1, "trade": 1}).sort(
        [("item_id", 1), ("entry_date", 1), ("entry_secs", 1)]
    )):
        by_item.setdefault(doc["item_id"], []).append(doc["trade"])
    cfg = db[CONFIG].find_one({"_id": CONFIG_ID}, {"_id": 0}) or {"name": "", "usd_inr_rate": 85, "items": []}
    # Strategy list (and "Strategy N" numbering) is built from everything stored, not just
    # the chosen range, so the list and numbering never shift when the dates change.
    # Order: AlgoTest's config order first, then anything else.
    stored = {str(i) for i in db[TRADES].distinct("item_id")}
    order = [str(i.get("item_id")) for i in cfg.get("items", [])]
    ids = [i for i in order if i in stored] + sorted(i for i in stored if i not in set(order))
    for iid in ids:
        by_item.setdefault(iid, [])
    first, last = _iso(_first_date(db)), _iso(_last_date(db))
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
                "name": f"Strategy {n}",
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


@router.get("/sync")
def get_sync(user: dict = Depends(_require_subadmin)) -> dict:
    from services import crypto_backtest_sync
    return _sync_public(crypto_backtest_sync.get_settings())


@router.put("/sync/config")
def put_sync_config(body: SyncConfigBody, user: dict = Depends(_require_subadmin)) -> dict:
    from services import crypto_backtest_sync
    try:
        return _sync_public(crypto_backtest_sync.save_settings(
            portfolio_id=body.portfolio_id, enabled=body.enabled, run_at=body.run_at))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.post("/sync/run")
async def run_sync_now(body: Optional[SyncRunBody] = None, user: dict = Depends(_require_subadmin)) -> dict:
    """Starts a sync in the background (it can take minutes) — poll GET /sync for the result."""
    import asyncio

    from services import crypto_backtest_sync
    if crypto_backtest_sync._run_lock.locked():
        raise HTTPException(status_code=409, detail="A sync is already running")
    body = body or SyncRunBody()
    start = _iso(_parse_day(body.start_date, "start_date"))
    end = _iso(_parse_day(body.end_date, "end_date"))
    task = asyncio.create_task(crypto_backtest_sync.run_sync(
        trigger=f"manual by {user.get('name') or user.get('mobile') or ''}".strip(), start_date=start, end_date=end))
    _sync_tasks.add(task)
    task.add_done_callback(_sync_tasks.discard)
    return {"started": True}
