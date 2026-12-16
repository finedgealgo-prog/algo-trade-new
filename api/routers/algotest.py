"""
routers/algotest.py
───────────────────
AlgoTest Positions page (algo-admin AlgoTestPositions.tsx, FastForward2-style):
  - log into algotest.in from our backend (services/algotest_client.py)
  - list AlgoTest live / forward-test (paper) strategies, grouped by
    AlgoTest portfolio group, with live ₹ MTM
  - our-side Target / SL / Lock / Trail SL at overall / group / strategy
    level, squared off via AlgoTest when hit (services/algotest_risk.py)
  - investor logins: read-only, their sub-admin's session, one broker (_owner_uid)
"""

from __future__ import annotations

from typing import Any, Literal, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from services import algotest_client, algotest_risk
from shared.auth.dependency import get_current_user

router = APIRouter(prefix="/algo/algotest", tags=["algotest"])

Environment = Literal["live", "paper"]
Scope = Literal["all", "broker", "group", "strategy"]


def _uid(user: dict) -> str:
    uid = str(user.get("_id") or "")
    if not uid:
        raise HTTPException(status_code=401, detail="login required")
    return uid


# ── investors (role=investor, see routers/investors.py): read-only, one broker ──
# An investor has no AlgoTest login of their own: they read the sub-admin who created
# them (created_by), see only the AlgoTest broker account linked to them
# (algotest_broker_id), and every action endpoint refuses them.
def _is_investor(user: dict) -> bool:
    return str(user.get("role") or "") == "investor"


def _owner_uid(user: dict) -> str:
    """Whose AlgoTest session to read: an investor reads their sub-admin's."""
    if _is_investor(user):
        owner = str(user.get("created_by") or "")
        if not owner or not str(user.get("algotest_broker_id") or ""):
            raise HTTPException(status_code=403, detail="No AlgoTest account is linked to this login yet")
        return owner
    return _uid(user)


def _no_investor(user: dict = Depends(get_current_user)) -> dict:
    if _is_investor(user):
        raise HTTPException(status_code=403, detail="Investor logins have read-only access to positions")
    return user


def _raise(exc: algotest_client.AlgoTestError):
    raise HTTPException(status_code=exc.status_code, detail=str(exc))


class LoginRequest(BaseModel):
    phone: Optional[str] = None
    password: Optional[str] = None
    save_credentials: bool = True


class ManualSessionRequest(BaseModel):
    cookie: str
    csrf: str = ""


class SaveRiskRequest(BaseModel):
    environment: Environment
    scope: Scope
    target_id: str = "all"
    name: str = ""
    StopLoss: Optional[float] = None
    Target: Optional[float] = None
    LockAndTrail: Optional[dict[str, Any]] = None
    OverallTrailSL: Optional[dict[str, Any]] = None


class DisableRiskRequest(BaseModel):
    environment: Environment
    scope: Scope
    target_id: str = "all"


class ArchiveRequest(BaseModel):
    environment: Environment
    execution_ids: list[str]


class SquareOffRequest(BaseModel):
    environment: Environment
    scope: Scope
    target_id: str = "all"


@router.get("/session")
def session(user: dict = Depends(get_current_user)) -> dict:
    status = algotest_client.session_status(_owner_uid(user))
    if _is_investor(user):
        # the sub-admin's AlgoTest phone isn't the investor's business
        status = {**status, "phone": "", "has_credentials": bool(status.get("has_credentials")), "read_only": True}
    return status


@router.post("/login")
async def login(body: LoginRequest, user: dict = Depends(_no_investor)) -> dict:
    try:
        return await algotest_client.login(_uid(user), body.phone, body.password, body.save_credentials)
    except algotest_client.AlgoTestError as exc:
        _raise(exc)


@router.post("/session/manual")
def manual_session(body: ManualSessionRequest, user: dict = Depends(_no_investor)) -> dict:
    try:
        return algotest_client.save_manual_session(_uid(user), body.cookie, body.csrf)
    except algotest_client.AlgoTestError as exc:
        _raise(exc)


@router.post("/logout")
def logout(forget_credentials: bool = False, user: dict = Depends(_no_investor)) -> dict:
    return algotest_client.logout(_uid(user), forget_credentials)


@router.get("/positions")
async def positions(environment: Environment = "live", refresh: bool = False, window: bool = False, user: dict = Depends(get_current_user)) -> dict:
    """Position data from AlgoTest, re-fetched when the cache is older than
    ~10s (the page polls every 10s; the risk loop shares the same cache) —
    live prices come from /algo/ws/update, not from here.
    refresh=true (Refresh button) re-fetches if the cache is >2s old."""
    uid = _owner_uid(user)
    entry = await algotest_risk.get_executions(uid, environment, max_age=2.0 if refresh else algotest_risk.POSITIONS_POLL_SECONDS - 1.0)
    if entry.get("error") and not entry.get("executions"):
        raise HTTPException(status_code=entry.get("status_code", 502), detail=entry["error"])
    brokers = await algotest_risk.broker_names(uid)
    raw = entry.get("executions", [])
    window_info = None
    hist_ids: set[str] = set()
    if window:
        # "Session" tab: AlgoTest's list + executions it already dropped
        # (exited after midnight), for 5:30 PM IST -> next 5:30 PM IST
        raw, hist, w_start, w_end = algotest_risk.session_executions(uid, environment, raw)
        hist_ids = {str(ex.get("_id") or ex.get("id") or "") for ex in hist}
        window_info = {"start": w_start.isoformat(), "end": w_end.isoformat(), "from_history": len(hist_ids)}
    all_views = [algotest_risk.execution_view(ex, environment, brokers) for ex in raw]
    for v in all_views:
        v["from_history"] = v["id"] in hist_ids
    # archived (closed, hidden by the user) strategies: not listed, not in any MTM
    executions = algotest_risk.without_archived(uid, environment, all_views)
    risks = algotest_risk.rules_for(uid, environment)
    archived_count = len(algotest_risk.archived_ids(uid, environment))
    if _is_investor(user):
        broker_id = str(user.get("algotest_broker_id") or "")
        executions = [v for v in executions if v["broker_id"] == broker_id]
        # investors never see our strategy names: "Strategy 1", "Strategy 2", … numbered in a
        # stable order (AlgoTest execution id = creation order), so a number keeps meaning the
        # same strategy while the page re-sorts open / closed rows. A strategy outside any
        # portfolio uses its own name as group_name — masked the same way.
        for n, v in enumerate(sorted(executions, key=lambda v: v["id"]), 1):
            masked = f"Strategy {n}"
            if v["group_name"] == v["name"]:
                v["group_name"] = masked
            v["name"] = masked
        sids = {v["id"] for v in executions}
        gids = {v["group_id"] for v in executions}
        risks = {k: r for k, r in risks.items()
                 if k == f"broker:{broker_id}" or (k.startswith("strategy:") and k[9:] in sids) or (k.startswith("group:") and k[6:] in gids)}
        archived_count = 0
    # sidebar cards: every broker account that has strategies here
    broker_cards: dict[str, dict] = {}
    for v in executions:
        card = broker_cards.setdefault(v["broker_id"], {"id": v["broker_id"], "name": v["broker_name"], "broker_type": v["broker_type"]})
        card.setdefault("logged_until", (brokers.get(v["broker_id"]) or {}).get("logged_until"))
    return {
        "brokers": sorted(broker_cards.values(), key=lambda b: b["name"].lower()),
        "environment": environment,
        "fetched_at": entry.get("fetched_at"),
        "error": entry.get("error", ""),
        "executions": executions,
        "total_mtm": round(sum(v["mtm"] for v in executions), 2),
        "archived_count": archived_count,
        "window": window_info,
        # "<scope>:<target_id>" -> rule  (scope all -> "all:all")
        "risks": risks,
    }


@router.post("/risk/save")
def risk_save(body: SaveRiskRequest, user: dict = Depends(_no_investor)) -> dict:
    settings = body.model_dump(include={"StopLoss", "Target", "LockAndTrail", "OverallTrailSL"})
    try:
        return algotest_risk.save_rule(_uid(user), body.environment, body.scope, body.target_id, body.name, settings)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.post("/risk/disable")
def risk_disable(body: DisableRiskRequest, user: dict = Depends(_no_investor)) -> dict:
    doc = algotest_risk.disable_rule(_uid(user), body.environment, body.scope, body.target_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="no risk settings here")
    return doc


@router.post("/square-off")
async def square_off(body: SquareOffRequest, user: dict = Depends(_no_investor)) -> dict:
    """Manual square off — one strategy, a whole group, every strategy on
    one broker account, or everything open in the environment (Overall
    Square Off)."""
    uid = _uid(user)
    entry = await algotest_risk.get_executions(uid, body.environment, max_age=algotest_risk.POSITIONS_POLL_SECONDS)
    if entry.get("error") and not entry.get("executions"):
        raise HTTPException(status_code=entry.get("status_code", 502), detail=entry["error"])
    views = algotest_risk.without_archived(uid, body.environment,
                                           [algotest_risk.execution_view(ex, body.environment) for ex in entry.get("executions", [])])
    if body.scope == "all":
        targets = [v for v in views if v["active_on_server"]]
    elif body.scope == "broker":
        targets = [v for v in views if v["broker_id"] == body.target_id and v["active_on_server"]]
    elif body.scope == "group":
        targets = [v for v in views if v["group_id"] == body.target_id and v["active_on_server"]]
    else:
        targets = [v for v in views if v["id"] == body.target_id]
    if not targets:
        raise HTTPException(status_code=404, detail="nothing running to square off")
    # fresh AlgoTest check: skip anything already squared off there. A
    # running strategy still waiting for entry (no open legs) is still
    # squared off on request — that's the "Stop" action.
    still_open, already, checked = await algotest_risk.filter_still_open(
        uid, body.environment, [v["id"] for v in targets], require_open_legs=False)
    ok, failed = await algotest_risk.square_off_many(uid, still_open) if still_open else ([], {})
    algotest_risk.invalidate(uid, body.environment)
    # a squared-off strategy's own rule has nothing left to protect
    for ex_id in ok + already:
        algotest_risk.disable_rule(uid, body.environment, "strategy", ex_id)
    if body.scope != "strategy" and not failed:
        algotest_risk.disable_rule(uid, body.environment, body.scope, body.target_id)
    if failed and not ok:
        raise HTTPException(status_code=502, detail="; ".join(failed.values())[:400])
    return {"ok": not failed, "squared_off": ok, "already_squared_off": already, "checked": checked, "failed": failed}


@router.post("/archive")
async def archive(body: ArchiveRequest, user: dict = Depends(_no_investor)) -> dict:
    """Archive closed strategies (one, or a whole closed group): hidden from
    the page and excluded from every MTM from then on. Running ones are
    skipped and returned in skipped_running."""
    uid = _uid(user)
    entry = await algotest_risk.get_executions(uid, body.environment, max_age=algotest_risk.POSITIONS_POLL_SECONDS)
    views = [algotest_risk.execution_view(ex, body.environment) for ex in entry.get("executions", [])]
    done, skipped = algotest_risk.archive(uid, body.environment, views, body.execution_ids)
    return {"archived": done, "skipped_running": skipped}


@router.post("/unarchive")
def unarchive(body: ArchiveRequest, user: dict = Depends(_no_investor)) -> dict:
    return {"restored": algotest_risk.unarchive(_uid(user), body.environment, body.execution_ids)}


@router.get("/archived")
def archived(environment: Environment = "live", user: dict = Depends(_no_investor)) -> dict:
    return {"archived": algotest_risk.archived_list(_uid(user), environment)}
