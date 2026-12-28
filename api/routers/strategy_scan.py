"""
routers/strategy_scan.py
────────────────────────
algo-admin_2 Crypto → Strategy (CryptoStrategyScan.tsx): AlgoTest entry-time scan.
Runs on the signed-in user's own AlgoTest session (AlgoTest Positions page login).
Logic and rate-limit safety: services/strategy_time_scan.py.
"""

from __future__ import annotations

import re
import uuid
from datetime import date, datetime, timezone
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from bson import ObjectId

from services import algotest_client
from services import strategy_time_scan as scan
from services import algotest_portfolio_export as export
from shared.auth.dependency import get_current_user

router = APIRouter(prefix="/crypto/strategy-scan", tags=["strategy-scan"])


def _uid(user: dict = Depends(get_current_user)) -> str:
    uid = str(user.get("_id") or "")
    if not uid:
        raise HTTPException(status_code=401, detail="login required")
    if str(user.get("role") or "") == "investor":
        raise HTTPException(status_code=403, detail="Not available for investor logins")
    return uid


class CreateScan(BaseModel):
    name: str = ""
    payload: dict
    raw: bool = False  # payload is a pasted AlgoTest request: do not normalise it
    window_start: str = "21:00"
    window_end: str = "08:00"
    step_minutes: int = 5
    gap_seconds: int = scan.DEFAULT_GAP_SECONDS
    per_minute: int = scan.DEFAULT_PER_MINUTE  # most backtests sent to AlgoTest in any 60 seconds
    batch_size: int = scan.DEFAULT_BATCH  # times in flight together (max scan.MAX_BATCH)
    limit: Optional[int] = None  # 1 = test a single time first
    account: str = "primary"  # which AlgoTest login runs it (scan.ACCOUNTS)
    exit_time: Optional[str] = None  # HH:MM; when set it replaces the strategy's exit time


def _with_exit(body: "CreateScan") -> dict:
    """The payload, with the requested exit time applied (blank = exit as built)."""
    if not (body.exit_time or "").strip():
        return body.payload
    return {**body.payload, "strategy": scan.set_exit_time(body.payload["strategy"], body.exit_time.strip())}


class ResumeScan(BaseModel):
    batch_size: Optional[int] = None
    gap_seconds: Optional[int] = None
    per_minute: Optional[int] = None


def _bad(exc: scan.ScanError) -> HTTPException:
    return HTTPException(status_code=400, detail=str(exc))


def _public(job: dict) -> dict:
    job = {k: v for k, v in job.items() if k not in ("user_id", "unparsed_sample")}
    job["slots"] = [{k: v for k, v in s.items() if k != "key"} for s in job["slots"]]
    return job


@router.post("/preview")
def preview(body: CreateScan, uid: str = Depends(_uid)) -> dict:
    try:
        return scan.preview(_with_exit(body), body.window_start, body.raw)
    except scan.ScanError as exc:
        raise _bad(exc)


# async: scan.start() creates a task on the running event loop
@router.post("/jobs")
async def create(body: CreateScan, uid: str = Depends(_uid)) -> dict:
    try:
        if not _known(uid, body.account):
            raise scan.ScanError("Unknown AlgoTest account")
        if scan.running_job(uid, body.account):
            raise scan.ScanError("This AlgoTest account already has a backtest in progress — pick the other account or wait")
        job_id = scan.create_job(uid, name=body.name, payload=_with_exit(body), window_start=body.window_start,
                                 window_end=body.window_end, step_minutes=body.step_minutes,
                                 gap_seconds=body.gap_seconds, batch_size=body.batch_size, per_minute=body.per_minute, limit=body.limit, raw=body.raw,
                                 account=body.account)
        scan.start(uid, job_id)
        return _public(scan.get_job(uid, job_id))
    except scan.ScanError as exc:
        raise _bad(exc)


class RerunScan(BaseModel):
    account: str = "primary"
    name: str = ""
    window_start: str = "21:00"
    window_end: str = "23:50"
    exit_time: str = "17:29"  # an entry from 17:30 on exits at this time the next day


@router.post("/jobs/{job_id}/rerun")
async def rerun(job_id: str, body: RerunScan, uid: str = Depends(_uid)) -> dict:
    """A copy of a previous backtest (same definition, dates, step, pacing) with another entry-time
    window and exit time, run on the chosen AlgoTest account as a new backtest."""
    try:
        src = scan.get_job(uid, job_id)
        if not _known(uid, body.account):
            raise scan.ScanError("Unknown AlgoTest account")
        if scan.running_job(uid, body.account):
            raise scan.ScanError("This AlgoTest account already has a backtest in progress — pick another account or wait")
        payload = {**src["payload"], "strategy": scan.set_exit_time(src["payload"]["strategy"], body.exit_time)}
        name = body.name.strip() or f"{src.get('name') or 'scan'} {body.window_start}-{body.window_end} X{body.exit_time}"
        new_id = scan.create_job(uid, name=name, payload=payload, window_start=body.window_start, window_end=body.window_end,
                                 step_minutes=int(src.get("step_minutes") or 5), gap_seconds=int(src.get("gap_seconds") or scan.DEFAULT_GAP_SECONDS),
                                 batch_size=int(src.get("batch_size") or scan.DEFAULT_BATCH), per_minute=int(src.get("per_minute") or scan.DEFAULT_PER_MINUTE),
                                 raw=bool(src.get("raw")), account=body.account)
        scan._update(new_id, rerun_of=str(src["_id"]))  # the source row shows this run's progress
        scan.start(uid, new_id)
        return _public(scan.get_job(uid, new_id))
    except scan.ScanError as exc:
        raise _bad(exc)


@router.get("/jobs")
async def jobs(uid: str = Depends(_uid)) -> dict:
    docs = scan._db()[scan.JOBS].find({"user_id": uid}).sort("_id", -1).limit(300)
    return {
        "jobs": [scan.summary(d) for d in docs],
        "used_today": scan.used_today(uid),
        "min_gap_seconds": scan.MIN_GAP_SECONDS,
    }


@router.get("/jobs/{job_id}")
async def job(job_id: str, uid: str = Depends(_uid)) -> dict:
    try:
        return _public(scan.get_job(uid, job_id))
    except scan.ScanError as exc:
        raise _bad(exc)


@router.get("/jobs/{job_id}/results")
def results(job_id: str, times: Optional[str] = None, picks: Optional[str] = None, uid: str = Depends(_uid)) -> dict:
    try:
        slots = scan.get_job_slots(scan.get_job(uid, job_id)["_id"])
    except scan.ScanError as exc:
        raise _bad(exc)
    wanted = {t.strip() for t in times.split(",") if t.strip()} if times else None  # e.g. "00:05,06:50"
    # picks="00:05|monday,06:50|friday": only those entry times, and only trades entered on their weekday
    # (the Top performers tab never reads the other weekdays; this cuts the payload ~7x)
    days_of: dict[str, set[str]] = {}
    for item in (picks or "").split(","):
        t, _, d = item.strip().partition("|")
        if t and d in WEEKDAYS:
            days_of.setdefault(t, set()).add(d)
    if days_of:
        wanted = set(days_of)
    keys = {s["key"]: s["time"] for s in slots if s["status"] == "completed" and (wanted is None or s["time"] in wanted)}
    docs = {d["_id"]: d for d in scan._db()[scan.RESULTS].find({"_id": {"$in": list(keys)}, "user_id": uid})}
    def _wd(r: list) -> Optional[str]:
        try:
            ymd = int(r[0])
            return WEEKDAYS[date(ymd // 10000, ymd // 100 % 100, ymd % 100).weekday()]
        except (TypeError, ValueError, IndexError):
            return None

    # entry times stored from an AlgoTest portfolio backtest (scripts/import_algotest_portfolio_results.py):
    # for those (time, day) AlgoTest's own trades replace the scan's
    over: dict[tuple[str, str], list] = {}
    if days_of:
        want_ids = [f"{uid}:{job_id}|{t}|{d}" for t, ds in days_of.items() for d in ds]
        for o in scan._db()["strategy_scan_pick_results"].find({"_id": {"$in": want_ids}}, {"time": 1, "day": 1, "trades": 1}):
            over[(o["time"], o["day"])] = o["trades"]

    def _trades(t: str, rows: list) -> list:
        if t not in days_of:
            return rows
        out = []
        for d in days_of[t]:
            src = over.get((t, d))
            out += [r for r in (src if src is not None else rows) if _wd(r) in (d, None)]
        return out

    done = {t for k, t in keys.items() if k in docs}
    extra = [{"time": t, "trades": _trades(t, [])} for t in days_of if t not in done and any((t, d) in over for d in days_of[t])]
    return {"results": [{"time": t, "trades": _trades(t, docs[k]["trades"])} for k, t in keys.items() if k in docs] + extra}


# ── AlgoTest accounts: any number, added on the AlgoTest Accounts page ─────────
# "primary" is the AlgoTest Positions login; every other account is a row in ACCOUNTS_COLL and
# its login lives in algotest_session under scan.session_uid(user, account id).
ACCOUNTS_COLL = "strategy_scan_accounts"


def _accounts_db():
    return scan._db()[ACCOUNTS_COLL]


def _records(uid: str) -> list[dict]:
    docs = list(_accounts_db().find({"user_id": uid}).sort("created_at", 1))
    if not any(d["aid"] == "2" for d in docs):  # the earlier fixed "Account 2" becomes a normal account
        legacy = algotest_client.get_session(scan.session_uid(uid, "2")) or {}
        if legacy.get("phone"):
            doc = {"user_id": uid, "aid": "2", "label": "Account 2", "created_at": scan._now()}
            _accounts_db().insert_one(doc)
            docs.append(doc)
    return docs


def _known(uid: str, account: str) -> bool:
    return account == "primary" or any(d["aid"] == account for d in _records(uid))


def _account_view(uid: str, account: str, label: str) -> dict:
    st = algotest_client.session_status(scan.session_uid(uid, account))
    busy = scan.running_job(uid, account)
    name = ""
    if busy:
        doc = scan._db()[scan.JOBS].find_one({"_id": ObjectId(busy)}, {"name": 1}) or {}
        name = doc.get("name") or ""
    return {
        "id": account,
        "label": label,
        "phone": st["phone"],
        "configured": st["has_credentials"] or st["logged_in"],
        "has_credentials": st["has_credentials"],
        "expires_in_seconds": st["expires_in_seconds"],
        "logged_in": st["logged_in"],
        "last_error": st["last_error"],
        "busy_job_id": busy,
        "busy_job_name": name,
    }


def _view_of(uid: str, account: str) -> dict:
    if account == "primary":
        return _account_view(uid, "primary", "Account 1 (AlgoTest Positions)")
    doc = next((d for d in _records(uid) if d["aid"] == account), None)
    if not doc:
        raise HTTPException(status_code=404, detail="Unknown AlgoTest account")
    return _account_view(uid, account, doc.get("label") or account)


@router.get("/accounts")
async def accounts(uid: str = Depends(_uid)) -> dict:
    rows = [_account_view(uid, "primary", "Account 1 (AlgoTest Positions)")]
    rows += [_account_view(uid, d["aid"], d.get("label") or d["aid"]) for d in _records(uid)]
    return {"accounts": rows}


class AccountBody(BaseModel):
    label: str = ""
    phone: str
    password: str = ""  # empty on edit = keep the stored one


def _store(uid: str, account: str, body: AccountBody) -> None:
    phone = algotest_client._normalize_phone(body.phone)
    if not phone:
        raise HTTPException(status_code=400, detail="Enter the AlgoTest phone number")
    sid = scan.session_uid(uid, account)
    stored = algotest_client.get_session(sid) or {}
    password = body.password or stored.get("password") or ""
    if not password:
        raise HTTPException(status_code=400, detail="Enter the AlgoTest password")
    for other in _records(uid):  # one login per AlgoTest number
        if other["aid"] != account and (algotest_client.get_session(scan.session_uid(uid, other["aid"])) or {}).get("phone") == phone:
            raise HTTPException(status_code=400, detail=f"{phone} is already added as {other.get('label') or other['aid']}")
    if phone != stored.get("phone") or body.password:
        algotest_client.logout(sid, forget_credentials=True)  # new login: drop the old session
    algotest_client._coll().update_one({"_id": sid}, {"$set": {"phone": phone, "password": password}}, upsert=True)


@router.post("/accounts")
async def add_account(body: AccountBody, uid: str = Depends(_uid)) -> dict:
    """Add an AlgoTest login. Nothing is sent to AlgoTest here: use Login, or it logs in by itself
    when its first backtest is sent."""
    if not body.password:
        raise HTTPException(status_code=400, detail="Enter the AlgoTest password")
    aid = uuid.uuid4().hex[:8]
    _store(uid, aid, body)
    label = body.label.strip() or f"Account {len(_records(uid)) + 2}"
    _accounts_db().insert_one({"user_id": uid, "aid": aid, "label": label, "created_at": scan._now()})
    return _view_of(uid, aid)


@router.put("/accounts/{account}")
async def edit_account(account: str, body: AccountBody, uid: str = Depends(_uid)) -> dict:
    if account == "primary" or not _known(uid, account):
        raise HTTPException(status_code=400, detail="Only accounts added on this page can be edited (Account 1 is the AlgoTest Positions login)")
    if scan.running_job(uid, account):
        raise HTTPException(status_code=400, detail="A backtest is running on this account")
    _store(uid, account, body)
    if body.label.strip():
        _accounts_db().update_one({"user_id": uid, "aid": account}, {"$set": {"label": body.label.strip()}})
    return _view_of(uid, account)


@router.delete("/accounts/{account}")
async def delete_account(account: str, uid: str = Depends(_uid)) -> dict:
    if account == "primary" or not _known(uid, account):
        raise HTTPException(status_code=400, detail="This account cannot be removed")
    if scan.running_job(uid, account):
        raise HTTPException(status_code=400, detail="A backtest is running on this account")
    algotest_client.logout(scan.session_uid(uid, account), forget_credentials=True)
    algotest_client._coll().delete_one({"_id": scan.session_uid(uid, account)})
    _accounts_db().delete_many({"user_id": uid, "aid": account})
    return {"ok": True}


@router.post("/accounts/{account}/login")
async def login_account(account: str, uid: str = Depends(_uid)) -> dict:
    """Log in to AlgoTest now with the stored phone/password of this account."""
    if not _known(uid, account):
        raise HTTPException(status_code=400, detail="Unknown AlgoTest account")
    if scan.running_job(uid, account):
        raise HTTPException(status_code=400, detail="A backtest is running on this account")
    try:
        await algotest_client.login(scan.session_uid(uid, account))
    except algotest_client.AlgoTestError as exc:
        raise HTTPException(status_code=exc.status_code if exc.status_code < 500 else 502, detail=str(exc))
    return _view_of(uid, account)


def _f(name: str, ns: str) -> str:
    """Pref field of a tab family: "" = the original tabs, "new" = the New day-wise / New top performance tabs."""
    return f"{name}_{ns}" if ns in ("new", "acomb") else name


# ── Day-wise combine: entry times the user switched off (kept until switched on again) ──
class CombineOff(BaseModel):
    off: list[str]


@router.get("/prefs/combine-off")
async def get_combine_off(ns: str = "", uid: str = Depends(_uid)) -> dict:
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"off": doc.get(_f("combine_off", ns)) or []}


@router.put("/prefs/combine-off")
async def put_combine_off(body: CombineOff, ns: str = "", uid: str = Depends(_uid)) -> dict:
    off = sorted({o[:120] for o in body.off if o})[:5000]
    scan._db()["strategy_scan_prefs"].update_one({"_id": uid}, {"$set": {_f("combine_off", ns): off}}, upsert=True)
    return {"off": off}


class TopPicks(BaseModel):
    picks: list[str]


@router.get("/prefs/top-picks")
async def get_top_picks(ns: str = "", uid: str = Depends(_uid)) -> dict:
    """Entry times ticked in the "Top performers" tab (jobId|time|day), for its combined result."""
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"picks": doc.get(_f("top_picks", ns)) or []}


@router.put("/prefs/top-picks")
async def put_top_picks(body: TopPicks, ns: str = "", uid: str = Depends(_uid)) -> dict:
    picks = sorted({p[:120] for p in body.picks if p})[:5000]
    scan._db()["strategy_scan_prefs"].update_one({"_id": uid}, {"$set": {_f("top_picks", ns): picks}}, upsert=True)
    return {"picks": picks}


# Top performers: per weekday, the time its list was last updated. The "new day-wise list" shows the
# entry times selected in a backtest report after that time. Default for every day: 17 Dec 2026 00:00 IST.
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
DEFAULT_TOP_UPDATE_AT = "2026-12-16T18:30:00+00:00"


def _top_update_at(doc: dict, ns: str = "") -> dict:
    stored = doc.get(_f("top_update_at", ns)) or {}
    return {d: stored.get(d) or DEFAULT_TOP_UPDATE_AT for d in WEEKDAYS}


@router.get("/prefs/top-update")
async def get_top_update(ns: str = "", uid: str = Depends(_uid)) -> dict:
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"updated_at": _top_update_at(doc, ns)}


class TopUpdate(BaseModel):
    day: str
    picks: list[str]  # the full Top performers tick list after finalising


@router.post("/prefs/top-update")
async def post_top_update(body: TopUpdate, ns: str = "", uid: str = Depends(_uid)) -> dict:
    """Finalise a day: save the ticks (new day-wise items the user checked included) and stamp
    this day's update time = now. Items selected before it no longer show in the new list."""
    if body.day not in WEEKDAYS:
        raise HTTPException(status_code=400, detail="unknown day")
    picks = sorted({p[:120] for p in body.picks if p})[:5000]
    now = datetime.now(timezone.utc).isoformat()
    coll = scan._db()["strategy_scan_prefs"]
    coll.update_one({"_id": uid}, {"$set": {_f("top_picks", ns): picks, f"{_f('top_update_at', ns)}.{body.day}": now}}, upsert=True)
    return {"picks": picks, "updated_at": _top_update_at(coll.find_one({"_id": uid}) or {}, ns)}


# New day-wise combine: per weekday the latest saved list (entry-time ids) and when it was last updated.
# Entry times selected in a report after that time are the day's "new strategies".
class DayList(BaseModel):
    picks: list[str]


@router.get("/prefs/day-lists")
async def get_day_lists(ns: str = "", uid: str = Depends(_uid)) -> dict:
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"lists": doc.get("day_lists_acomb" if ns == "acomb" else "day_lists") or {}}


@router.put("/prefs/day-lists/{day}")
async def put_day_list(day: str, body: DayList, ns: str = "", uid: str = Depends(_uid)) -> dict:
    if day not in WEEKDAYS:
        raise HTTPException(status_code=400, detail="unknown day")
    picks = sorted({p[:120] for p in body.picks if p and p.endswith(f"|{day}")})[:5000]
    now = datetime.now(timezone.utc).isoformat()
    scan._db()["strategy_scan_prefs"].update_one({"_id": uid}, {"$set": {f"{'day_lists_acomb' if ns == 'acomb' else 'day_lists'}.{day}": {"picks": picks, "updated_at": now}}}, upsert=True)
    return {"day": day, "picks": picks, "updated_at": now}


@router.get("/prefs/day-ext")
async def get_day_ext(uid: str = Depends(_uid)) -> dict:
    """AlgoTest strategies added to a day list of New day-wise combine (they are not scan picks): {day: [item]}."""
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"ext": doc.get("day_ext") or {}}


class DayExtImport(BaseModel):
    portfolio_id: str
    account: str = "primary"
    day: str


@router.post("/prefs/day-ext/import")
async def import_day_ext(body: DayExtImport, uid: str = Depends(_uid)) -> dict:
    """Every strategy of an AlgoTest portfolio is added to a day's list. Its trades come from the Strategy Backtest dataset
    that holds it (own / old / new / cryptox); a strategy no dataset knows is refused with its name."""
    from api.routers import crypto_backtest as cb

    if body.day not in WEEKDAYS:
        raise HTTPException(status_code=400, detail="unknown day")
    if not _known(uid, body.account):
        raise HTTPException(status_code=404, detail="Unknown AlgoTest account")
    sid = scan.session_uid(uid, body.account)
    try:
        port = await algotest_client.request(sid, "GET", f"/portfolio/{body.portfolio_id}", timeout=40)
    except algotest_client.AlgoTestError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))
    db = cb._db()
    where: dict[str, str] = {}
    for source, (_t, cfg_id, _u) in cb.SOURCES.items():
        for i in (db[cb.CONFIG].find_one({"_id": cfg_id}) or {}).get("items", []):
            where.setdefault(str(i.get("item_id")), source)
    now = datetime.now(timezone.utc).isoformat()
    items, unknown = [], []
    for st in port.get("strategies") or []:
        iid = str(st.get("_id"))
        name = str(st.get("name") or iid)
        if iid not in where:
            unknown.append(name)
            continue
        try:
            saved = await algotest_client.request(sid, "GET", f"/strategy/{iid}", timeout=40)
            hhmm = export.entry_hhmm(saved.get("strategy") or {})
        except Exception:  # noqa: BLE001
            hhmm = None
        if not hhmm:
            m = re.search(r"(\d{2}):(\d{2})", name)
            hhmm = f"{m.group(1)}:{m.group(2)}" if m else None
        if not hhmm:
            unknown.append(name)
            continue
        items.append({"id": f"bt|{where[iid]}|{iid}|{body.day}", "item_id": iid, "source": where[iid], "name": name,
                      "time": hhmm, "day": body.day, "qty": st.get("multiplier", 1), "at": now})
    if not items:
        raise HTTPException(status_code=400, detail="None of the portfolio's strategies is in the Strategy Backtest data" + (f": {', '.join(unknown[:5])}" if unknown else ""))
    prefs = scan._db()["strategy_scan_prefs"]
    cur = (prefs.find_one({"_id": uid}) or {}).get("day_ext", {}).get(body.day, [])
    keep = [c for c in cur if c["id"] not in {i["id"] for i in items}]
    prefs.update_one({"_id": uid}, {"$set": {f"day_ext.{body.day}": keep + items}}, upsert=True)
    return {"day": body.day, "added": items, "skipped": unknown, "portfolio": port.get("name") or ""}


# AlgoTest combined: every strategy of the two portfolios (datasets "new" + "acomb"), one entry per weekday it runs on
ACOMB_SOURCES = ("old2", "acomb")


@router.get("/prefs/acomb/items")
async def acomb_items(uid: str = Depends(_uid)) -> dict:
    from api.routers import crypto_backtest as cb
    from services import crypto_backtest_sync as cbs

    db = cb._db()
    items, portfolios = [], []
    for source in ACOMB_SOURCES:
        cfg = db[cb.CONFIG].find_one({"_id": cb.SOURCES[source][1]}) or {}
        pname = str(cfg.get("name") or source)
        portfolios.append({"source": source, "name": pname, "id": cbs.get_settings(source)["portfolio_id"], "count": len(cfg.get("items") or [])})
        for it in cfg.get("items") or []:
            iid, name = str(it.get("item_id")), str(it.get("name") or it.get("item_id"))
            m = re.search(r"(\d{2}):(\d{2})", name)
            wd = it.get("weekdays") or {}
            for day in WEEKDAYS:
                if wd.get(day):
                    items.append({"id": f"bt|{source}|{iid}|{day}", "item_id": iid, "source": source, "name": name, "portfolio": pname,
                                  "time": f"{m.group(1)}:{m.group(2)}" if m else "", "day": day, "qty": it.get("multiplier", 1), "at": ""})
    return {"items": items, "portfolios": portfolios}


@router.delete("/prefs/day-ext/{day}")
async def clear_day_ext(day: str, id: str = "", uid: str = Depends(_uid)) -> dict:
    """Remove one AlgoTest strategy (id) from a day list, or all of that day's when id is empty."""
    if day not in WEEKDAYS:
        raise HTTPException(status_code=400, detail="unknown day")
    prefs = scan._db()["strategy_scan_prefs"]
    cur = (prefs.find_one({"_id": uid}) or {}).get("day_ext", {}).get(day, [])
    prefs.update_one({"_id": uid}, {"$set": {f"day_ext.{day}": [c for c in cur if id and c["id"] != id]}}, upsert=True)
    return {"ok": True}


@router.get("/prefs/top-off")
async def get_top_off(ns: str = "", uid: str = Depends(_uid)) -> dict:
    """Entry times unticked in the Top performers combined result: listed there but not counted."""
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"off": doc.get(_f("top_off", ns)) or []}


@router.put("/prefs/top-off")
async def put_top_off(body: CombineOff, ns: str = "", uid: str = Depends(_uid)) -> dict:
    off = sorted({o[:120] for o in body.off if o})[:5000]
    scan._db()["strategy_scan_prefs"].update_one({"_id": uid}, {"$set": {_f("top_off", ns): off}}, upsert=True)
    return {"off": off}


class QtyBody(BaseModel):
    qty: dict[str, float]


@router.get("/prefs/qty")
async def get_qty(ns: str = "", uid: str = Depends(_uid)) -> dict:
    """Quantity (multiplier) of each entry time (jobId|time|day) in the combined results."""
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    return {"qty": doc.get(_f("qty", ns)) or {}}


@router.put("/prefs/qty")
async def put_qty(body: QtyBody, ns: str = "", uid: str = Depends(_uid)) -> dict:
    """Merge: only the given entry times change; qty 1 is the default and is not stored."""
    doc = scan._db()["strategy_scan_prefs"].find_one({"_id": uid}) or {}
    qty = dict(doc.get(_f("qty", ns)) or {})
    for key, value in list(body.qty.items())[:5000]:
        if not key or value is None or value < 0 or value > 100000:
            continue
        key = key[:120]
        if value == 1:
            qty.pop(key, None)
        else:
            qty[key] = float(value)
    scan._db()["strategy_scan_prefs"].update_one({"_id": uid}, {"$set": {_f("qty", ns): qty}}, upsert=True)
    return {"qty": qty}


# ── Top performers: saved sets (name + chosen days + ticked entry times with their qty) ──
class SnapshotBody(BaseModel):
    name: str
    days: list[str]
    top: int = 20
    metrics: list[str] = []
    picks: list[str]  # ticked entry times (jobId|time|day)
    qty: dict[str, float] = {}  # qty of those entry times
    kind: str = "top"  # "top" (Top performers) or "combine" (Day-wise combine)
    jobs: list[str] = []  # combine: ticked backtest cards
    time_from: str = ""  # combine: entry-time window
    time_to: str = ""


def _snap_clean(body: SnapshotBody) -> dict:
    name = body.name.strip()[:80]
    if not name:
        raise HTTPException(status_code=400, detail="Name is required")
    picks = sorted({p[:120] for p in body.picks if p})[:5000]
    return {
        "name": name,
        "days": [d[:12] for d in body.days][:7],
        "top": max(1, min(body.top, 200)),
        "metrics": [m[:30] for m in body.metrics][:10],
        "picks": picks,
        "kind": "combine" if body.kind == "combine" else "top",
        "jobs": [j[:40] for j in body.jobs][:500],
        "time_from": body.time_from[:5],
        "time_to": body.time_to[:5],
        "qty": {k[:120]: float(v) for k, v in body.qty.items() if k in picks and 0 <= v <= 100000},
    }


def _snap_out(d: dict) -> dict:
    d = {k: v for k, v in d.items() if k != "user_id"}
    d["_id"] = str(d["_id"])
    return d


@router.get("/snapshots")
async def list_snapshots(kind: str = "top", ns: str = "", uid: str = Depends(_uid)) -> dict:
    q: dict = {"user_id": uid, "ns": ns} if ns in ("new", "acomb") else {"user_id": uid, "ns": {"$nin": ["new", "acomb"]}}
    q["kind"] = "combine" if kind == "combine" else {"$ne": "combine"}
    docs = scan._db()["strategy_scan_snapshots"].find(q).sort("updated_at", -1)
    return {"snapshots": [_snap_out(d) for d in docs]}


@router.post("/snapshots")
async def create_snapshot(body: SnapshotBody, ns: str = "", uid: str = Depends(_uid)) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    doc = {**_snap_clean(body), "user_id": uid, "created_at": now, "updated_at": now}
    if ns in ("new", "acomb"):
        doc["ns"] = ns
    doc["_id"] = scan._db()["strategy_scan_snapshots"].insert_one(doc).inserted_id
    return _snap_out(doc)


@router.put("/snapshots/{snap_id}")
async def update_snapshot(snap_id: str, body: SnapshotBody, uid: str = Depends(_uid)) -> dict:
    try:
        oid = ObjectId(snap_id)
    except Exception:  # noqa: BLE001
        raise HTTPException(status_code=404, detail="Not found")
    doc = {**_snap_clean(body), "updated_at": datetime.now(timezone.utc).isoformat()}
    res = scan._db()["strategy_scan_snapshots"].find_one_and_update({"_id": oid, "user_id": uid}, {"$set": doc}, return_document=True)
    if not res:
        raise HTTPException(status_code=404, detail="Not found")
    return _snap_out(res)


@router.delete("/snapshots/{snap_id}")
async def delete_snapshot(snap_id: str, uid: str = Depends(_uid)) -> dict:
    try:
        oid = ObjectId(snap_id)
    except Exception:  # noqa: BLE001
        raise HTTPException(status_code=404, detail="Not found")
    scan._db()["strategy_scan_snapshots"].delete_one({"_id": oid, "user_id": uid})
    return {"ok": True}


# ── AlgoTest import (Top performers → Portfolio Settings) — only the user's own (primary) AlgoTest login ──

def _export_error(exc: Exception) -> HTTPException:
    if isinstance(exc, export.ExportError):
        return HTTPException(status_code=400, detail=str(exc))
    if isinstance(exc, algotest_client.AlgoTestError):
        return HTTPException(status_code=exc.status_code, detail=str(exc))
    return HTTPException(status_code=502, detail=f"AlgoTest import failed: {exc}")


@router.get("/algotest/portfolios")
async def algotest_portfolios(account: str = "primary", uid: str = Depends(_uid)) -> dict:
    if not _known(uid, account):
        raise HTTPException(status_code=404, detail="Unknown AlgoTest account")
    try:
        rows = await export.list_portfolios(uid, account)
    except Exception as exc:  # noqa: BLE001
        raise _export_error(exc)
    status = algotest_client.session_status(scan.session_uid(uid, account))
    return {"portfolios": rows, "account": status.get("phone", "")}


class ImportItem(BaseModel):
    pick_id: str
    multiplier: float = 1
    name: Optional[str] = None
    weekdays: Optional[dict[str, bool]] = None  # Strategy Backtest rows (pick_id "bt|<dataset>|<id>")


class ImportBody(BaseModel):
    items: list[ImportItem]
    portfolio_id: Optional[str] = None
    new_name: Optional[str] = None
    account: str = "primary"


@router.post("/algotest/import")
async def algotest_import(body: ImportBody, uid: str = Depends(_uid)) -> dict:
    if not _known(uid, body.account):
        raise HTTPException(status_code=404, detail="Unknown AlgoTest account")
    try:
        return await export.import_picks(uid, [i.model_dump() for i in body.items][:500], body.portfolio_id or None, body.new_name, body.account)
    except Exception as exc:  # noqa: BLE001
        raise _export_error(exc)


@router.get("/algotest/mapped")
async def algotest_mapped(account: str = "primary", uid: str = Depends(_uid)) -> dict:
    return {"mapped": export.mapped(uid, account)}


class RenameBody(BaseModel):
    name: str


@router.put("/jobs/{job_id}/name")
async def rename_job(job_id: str, body: RenameBody, uid: str = Depends(_uid)) -> dict:
    name = body.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Enter a name")
    try:
        doc = scan.get_job(uid, job_id)
    except scan.ScanError as exc:
        raise _bad(exc)
    scan._update(doc["_id"], name=name[:120])
    return {"name": name[:120]}


class MarkBody(BaseModel):
    mark: str = ""  # "selected" | "avoided" | "" (not marked)


@router.put("/jobs/{job_id}/mark")
async def mark_job(job_id: str, body: MarkBody, uid: str = Depends(_uid)) -> dict:
    """Your own verdict on a finished backtest's configuration, shown in Previous backtests."""
    if body.mark not in ("", "selected", "avoided"):
        raise HTTPException(status_code=400, detail="mark must be selected, avoided or empty")
    try:
        doc = scan.get_job(uid, job_id)
    except scan.ScanError as exc:
        raise _bad(exc)
    scan._update(doc["_id"], mark=body.mark)
    return {"mark": body.mark}


class PickedTime(BaseModel):
    time: str
    day: str


class SelectedBody(BaseModel):
    selected: list[PickedTime]


@router.put("/jobs/{job_id}/selected")
async def save_selected(job_id: str, body: SelectedBody, uid: str = Depends(_uid)) -> dict:
    """The (entry time, weekday) picks the user ticked for this scan; restored whenever it is opened."""
    try:
        doc = scan.get_job(uid, job_id)
    except scan.ScanError as exc:
        raise _bad(exc)
    days = {"monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"}
    # `at` = when this entry time was first selected (kept on later saves); the Top performers
    # "new day-wise list" shows what was selected after the day's last update time
    before = {(x.get("time"), x.get("day")): x.get("at") for x in (doc.get("selected") or []) if isinstance(x, dict)}
    now = datetime.now(timezone.utc).isoformat()
    seen, picks = set(), []
    for p in body.selected:
        if p.day in days and (p.time, p.day) not in seen:
            seen.add((p.time, p.day))
            item = {"time": p.time, "day": p.day}
            at = before.get((p.time, p.day)) or (now if (p.time, p.day) not in before else None)
            if at:
                item["at"] = at
            picks.append(item)
    scan._update(doc["_id"], selected=picks)
    return {"selected": picks}


@router.post("/jobs/{job_id}/resume")
async def resume(job_id: str, body: ResumeScan, uid: str = Depends(_uid)) -> dict:
    try:
        scan.start(uid, job_id, body.batch_size, body.gap_seconds, body.per_minute)
        return _public(scan.get_job(uid, job_id))
    except scan.ScanError as exc:
        raise _bad(exc)


@router.post("/jobs/{job_id}/stop")
async def stop(job_id: str, uid: str = Depends(_uid)) -> dict:
    try:
        scan.stop(uid, job_id)
        return _public(scan.get_job(uid, job_id))
    except scan.ScanError as exc:
        raise _bad(exc)
