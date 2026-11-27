"""
routers/algotest.py
───────────────────
AlgoTest Positions page (algo-admin AlgoTestPositions.tsx, FastForward2-style):
  - log into algotest.in from our backend (services/algotest_client.py)
  - list AlgoTest live / forward-test (paper) strategies, grouped by
    AlgoTest portfolio group, with live ₹ MTM
  - our-side Target / SL / Lock / Trail SL at overall / group / strategy
    level, squared off via AlgoTest when hit (services/algotest_risk.py)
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
    return algotest_client.session_status(_uid(user))


@router.post("/login")
async def login(body: LoginRequest, user: dict = Depends(get_current_user)) -> dict:
    try:
        return await algotest_client.login(_uid(user), body.phone, body.password, body.save_credentials)
    except algotest_client.AlgoTestError as exc:
        _raise(exc)


@router.post("/session/manual")
def manual_session(body: ManualSessionRequest, user: dict = Depends(get_current_user)) -> dict:
    try:
        return algotest_client.save_manual_session(_uid(user), body.cookie, body.csrf)
    except algotest_client.AlgoTestError as exc:
        _raise(exc)


@router.post("/logout")
def logout(forget_credentials: bool = False, user: dict = Depends(get_current_user)) -> dict:
    return algotest_client.logout(_uid(user), forget_credentials)


@router.get("/positions")
async def positions(environment: Environment = "live", refresh: bool = False, user: dict = Depends(get_current_user)) -> dict:
    """Position data from AlgoTest, re-fetched when the cache is older than
    ~10s (the page polls every 10s; the risk loop shares the same cache) —
    live prices come from /algo/ws/update, not from here.
    refresh=true (Refresh button) re-fetches if the cache is >2s old."""
    uid = _uid(user)
    entry = await algotest_risk.get_executions(uid, environment, max_age=2.0 if refresh else algotest_risk.POSITIONS_POLL_SECONDS - 1.0)
    if entry.get("error") and not entry.get("executions"):
        raise HTTPException(status_code=entry.get("status_code", 502), detail=entry["error"])
    brokers = await algotest_risk.broker_names(uid)
    all_views = [algotest_risk.execution_view(ex, environment, brokers) for ex in entry.get("executions", [])]
    # archived (closed, hidden by the user) strategies: not listed, not in any MTM
    executions = algotest_risk.without_archived(uid, environment, all_views)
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
        "archived_count": len(algotest_risk.archived_ids(uid, environment)),
        # "<scope>:<target_id>" -> rule  (scope all -> "all:all")
        "risks": algotest_risk.rules_for(uid, environment),
    }


@router.post("/risk/save")
def risk_save(body: SaveRiskRequest, user: dict = Depends(get_current_user)) -> dict:
    settings = body.model_dump(include={"StopLoss", "Target", "LockAndTrail", "OverallTrailSL"})
    try:
        return algotest_risk.save_rule(_uid(user), body.environment, body.scope, body.target_id, body.name, settings)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.post("/risk/disable")
def risk_disable(body: DisableRiskRequest, user: dict = Depends(get_current_user)) -> dict:
    doc = algotest_risk.disable_rule(_uid(user), body.environment, body.scope, body.target_id)
    if doc is None:
        raise HTTPException(status_code=404, detail="no risk settings here")
    return doc


@router.post("/square-off")
async def square_off(body: SquareOffRequest, user: dict = Depends(get_current_user)) -> dict:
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
async def archive(body: ArchiveRequest, user: dict = Depends(get_current_user)) -> dict:
    """Archive closed strategies (one, or a whole closed group): hidden from
    the page and excluded from every MTM from then on. Running ones are
    skipped and returned in skipped_running."""
    uid = _uid(user)
    entry = await algotest_risk.get_executions(uid, body.environment, max_age=algotest_risk.POSITIONS_POLL_SECONDS)
    views = [algotest_risk.execution_view(ex, body.environment) for ex in entry.get("executions", [])]
    done, skipped = algotest_risk.archive(uid, body.environment, views, body.execution_ids)
    return {"archived": done, "skipped_running": skipped}


@router.post("/unarchive")
def unarchive(body: ArchiveRequest, user: dict = Depends(get_current_user)) -> dict:
    return {"restored": algotest_risk.unarchive(_uid(user), body.environment, body.execution_ids)}


@router.get("/archived")
def archived(environment: Environment = "live", user: dict = Depends(get_current_user)) -> dict:
    return {"archived": algotest_risk.archived_list(_uid(user), environment)}
