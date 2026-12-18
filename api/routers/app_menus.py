"""
routers/app_menus.py
────────────────────
Admin API for the `app_menus` collection (seeded by scripts/seed_app_menus.py): the menus the web
app shows to each kind of login. Admin only. Every role (admin / subadmin / user / investor) has its
own separate menu tree; document shape is described in the seed script.

  GET    /algo/menus/me             → the active menus of the logged-in user's own role (any login)
  GET    /algo/menus/admin          → every menu (flat, sorted) for the Menu Management page
  POST   /algo/menus                → add a menu / submenu
  PUT    /algo/menus/landing        → {role, key}: the page that role lands on right after login (key=null clears)
  POST   /algo/menus/{id}/copy      → {roles}: copy this menu (a group with all its submenus) into other roles' menus
  PUT    /algo/menus/reorder        → drag-and-drop result: [{id, parent_key, order}], applied together
  PUT    /algo/menus/{id}           → edit label / path / route_patterns / icon / conditions /
                                      is_active / open_in
  DELETE /algo/menus/{id}           → remove a menu (a group takes its submenus with it)

The tree can nest up to MAX_DEPTH levels: a menu is a group (holds submenus, which may be groups too)
or a plain link. Moving a group moves everything under it. `key` never changes once created, even
when a menu is moved.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any, Optional

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from api.routers.investors import _verified_user
from shared.db.mongo import get_mongo

router = APIRouter(prefix="/algo/menus", tags=["menus"])

COLLECTION = "app_menus"
SETTINGS_COLLECTION = "app_menu_settings"   # {_id: role, landing_key}
ROLES = ("admin", "subadmin", "user_free", "user", "investor_annual_return", "investor_profit_sharing")
OPEN_IN = ("self", "new_tab")
MAX_DEPTH = 4  # main menu + 3 levels of submenus


def _depth(by_key: dict[str, dict], key: Optional[str]) -> int:
    """Levels from the top down to (and including) this menu; 0 for 'no parent'."""
    n = 0
    while key and key in by_key and n <= MAX_DEPTH + 1:
        n += 1
        key = by_key[key].get("parent_key")
    return n


def _height(children: dict[str, list[dict]], key: str) -> int:
    """Levels in the subtree under this menu, itself included."""
    kids = children.get(key, [])
    return 1 + max((_height(children, k["key"]) for k in kids), default=0)


def _is_inside(by_key: dict[str, dict], key: Optional[str], ancestor_key: str) -> bool:
    """True when `key` is `ancestor_key` or sits anywhere below it."""
    seen = 0
    while key and seen <= MAX_DEPTH + 2:
        if key == ancestor_key:
            return True
        key = (by_key.get(key) or {}).get("parent_key")
        seen += 1
    return False


def _admin(user: dict = Depends(_verified_user)) -> dict:
    if not user.get("is_admin"):
        raise HTTPException(status_code=403, detail="Only an admin can manage menus")
    return user


def _col():
    return get_mongo().raw[COLLECTION]


def _out(d: dict) -> dict:
    d = dict(d)
    d["id"] = str(d.pop("_id"))
    for k in ("created_at", "updated_at"):
        if isinstance(d.get(k), datetime):
            d[k] = d[k].isoformat()
    return d


def _oid(value: str) -> ObjectId:
    if not ObjectId.is_valid(value):
        raise HTTPException(status_code=404, detail="Menu not found")
    return ObjectId(value)


def _clean_path(value: str, field: str = "URL") -> str:
    v = (value or "").strip()
    if v and not (v.startswith("/") or re.match(r"^https?://", v)):
        raise HTTPException(status_code=400, detail=f"{field} must start with / (or http:// for an external link).")
    return v


def _clean_patterns(values: list[str]) -> list[str]:
    out: list[str] = []
    for raw in values or []:
        v = (raw or "").strip()
        if not v:
            continue
        if not v.startswith("/"):
            raise HTTPException(status_code=400, detail=f"Dynamic URL “{v}” must start with /  (use :id for a changing part, e.g. /scanner/backtest/:strategyId).")
        if v not in out:
            out.append(v)
    return out


def _clean_conditions(values: list[dict]) -> list[dict]:
    out = []
    for c in values or []:
        key = str(c.get("key") or "").strip()
        if not key:
            continue
        out.append({
            "source": str(c.get("source") or "scanner_access").strip() or "scanner_access",
            "key": key,
            "equals": bool(c.get("equals", True)),
        })
    return out


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-") or "menu"


class MenuCreate(BaseModel):
    role: str                          # whose menu: admin | subadmin | user | investor
    label: str = Field(min_length=1, max_length=80)
    type: str = "link"                 # "group" | "link"
    parent_key: Optional[str] = None   # a group's key (same role) = submenu; None = top-level
    path: str = ""
    icon: str = ""
    route_patterns: list[str] = Field(default_factory=list)
    conditions: list[dict[str, Any]] = Field(default_factory=list)
    open_in: str = "self"
    is_active: bool = True


class MenuUpdate(BaseModel):
    label: Optional[str] = Field(default=None, min_length=1, max_length=80)
    path: Optional[str] = None
    icon: Optional[str] = None
    route_patterns: Optional[list[str]] = None
    conditions: Optional[list[dict[str, Any]]] = None
    open_in: Optional[str] = None
    is_active: Optional[bool] = None


class ReorderItem(BaseModel):
    id: str
    parent_key: Optional[str] = None
    order: int


class ReorderBody(BaseModel):
    items: list[ReorderItem]


def menu_role_of(user: dict) -> str:
    """Which menu tree a login follows. An investor follows their plan (annual return / profit sharing)."""
    if user.get("is_admin"):
        return "admin"
    role = str(user.get("role") or "")
    if role == "subadmin":
        return "subadmin"
    if role == "investor":
        # logins created before plans existed are profit sharing (same as investors.py)
        return "investor_annual_return" if user.get("plan") == "annual_return" else "investor_profit_sharing"
    # plain user: no active paid plan -> the one shared "free user" menu; buying a plan moves them to "user"
    return "user" if _has_paid_plan(str(user.get("_id") or "")) else "user_free"


def _has_paid_plan(user_id: str) -> bool:
    """True if the user has an active, unexpired paid plan in ANY product (simulator / terminal / scanner /
    signal / algo-trade). The system-created Free rows (reference_by == system_free) never count."""
    if not user_id:
        return False
    db = get_mongo().raw
    now = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()   # ISO strings compare in time order
    live = {"$or": [{"expires_at": None}, {"expires_at": {"$exists": False}}, {"expires_at": {"$gt": now}}]}
    paid = {"reference_by": {"$ne": "system_free"}}
    checks = (
        ("sim_user_subscriptions", {"status": 1}),                      # simulator / crypto plans (1 = active)
        ("user_subscriptions", {"status": "active"}),                   # terminal / scanner / signal / all-access
        ("algotrade_user_subscriptions", {"status": "active"}),         # algo-trade tiers
    )
    for coll, status in checks:
        if db[coll].find_one({"user_id": user_id, **status, **paid, "$and": [live]}, {"_id": 1}):
            return True
    return False


@router.get("/me")
def my_menus(user: dict = Depends(_verified_user)) -> dict:
    """Flat list of the caller's active menus. The page builds the tree, and applies each menu's
    `conditions` (e.g. scanner access flags) because those values live on the scanner service."""
    role = menu_role_of(user)
    docs = _col().find({"role": role, "is_active": True}, {"created_at": 0, "updated_at": 0, "meta": 0, "role": 0}).sort("order", 1)
    setting = get_mongo().raw[SETTINGS_COLLECTION].find_one({"_id": role}) or {}
    return {"role": role, "landing_key": setting.get("landing_key") or "", "menus": [_out(d) for d in docs]}


@router.get("/admin")
def list_menus(_: dict = Depends(_admin)) -> dict:
    docs = [_out(d) for d in _col().find({}).sort([("order", 1)])]
    landing = {d["_id"]: d.get("landing_key") or "" for d in get_mongo().raw[SETTINGS_COLLECTION].find({})}
    return {"menus": docs, "roles": list(ROLES), "landing": landing}


@router.post("")
def create_menu(body: MenuCreate, _: dict = Depends(_admin)) -> dict:
    col = _col()
    if body.role not in ROLES:
        raise HTTPException(status_code=400, detail="Unknown role.")
    if body.type not in ("group", "link"):
        raise HTTPException(status_code=400, detail="type must be group or link")
    if body.open_in not in OPEN_IN:
        raise HTTPException(status_code=400, detail="open_in must be self or new_tab")
    parent = None
    if body.parent_key:
        parent = col.find_one({"key": body.parent_key})
        if not parent or parent.get("type") != "group" or parent.get("role") != body.role:
            raise HTTPException(status_code=400, detail="A submenu can only go under a group of the same role.")
        by_key = {d["key"]: d for d in col.find({"role": body.role}, {"key": 1, "parent_key": 1})}
        if _depth(by_key, body.parent_key) + 1 > MAX_DEPTH:
            raise HTTPException(status_code=400, detail=f"Menus can nest only {MAX_DEPTH} levels deep.")
    path = _clean_path(body.path)
    if body.type == "link" and not path:
        raise HTTPException(status_code=400, detail="A link needs a URL.")
    base = f"{body.parent_key}.{_slug(body.label)}" if body.parent_key else f"{body.role}.{_slug(body.label)}"
    key, n = base, 2
    while col.find_one({"key": key}, {"_id": 1}):
        key, n = f"{base}-{n}", n + 1
    last = col.find({"role": body.role, "parent_key": body.parent_key}).sort("order", -1).limit(1)
    order = (next(iter(last), {}).get("order", 0) or 0) + 10
    now = datetime.now(timezone.utc)
    doc = {
        "role": body.role, "key": key, "parent_key": body.parent_key, "type": body.type, "label": body.label.strip(),
        "path": path if body.type == "link" else "", "icon": body.icon.strip() if not body.parent_key else "",
        "order": order, "conditions": _clean_conditions(body.conditions),
        "route_patterns": _clean_patterns(body.route_patterns) if body.type == "link" else [],
        "is_active": body.is_active, "open_in": body.open_in, "meta": {}, "created_at": now, "updated_at": now,
    }
    res = col.insert_one(doc)
    return _out({**doc, "_id": res.inserted_id})


class LandingBody(BaseModel):
    role: str
    key: Optional[str] = None


@router.put("/landing")
def set_landing(body: LandingBody, _: dict = Depends(_admin)) -> dict:
    if body.role not in ROLES:
        raise HTTPException(status_code=400, detail="Unknown role.")
    if body.key:
        doc = _col().find_one({"key": body.key, "role": body.role})
        if not doc or doc.get("type") != "link":
            raise HTTPException(status_code=400, detail="The landing page must be one of this role's menu links.")
        if not doc.get("is_active", True):
            raise HTTPException(status_code=400, detail="That menu is inactive — turn it on first.")
    get_mongo().raw[SETTINGS_COLLECTION].update_one(
        {"_id": body.role}, {"$set": {"landing_key": body.key or "", "updated_at": datetime.now(timezone.utc)}}, upsert=True
    )
    return {"role": body.role, "landing_key": body.key or ""}


class CopyBody(BaseModel):
    roles: list[str]


def _new_key(col, parent_key: Optional[str], role: str, label: str) -> str:
    base = f"{parent_key}.{_slug(label)}" if parent_key else f"{role}.{_slug(label)}"
    key, n = base, 2
    while col.find_one({"key": key}, {"_id": 1}):
        key, n = f"{base}-{n}", n + 1
    return key


def _clone(col, src: dict, role: str, parent_key: Optional[str], now: datetime) -> dict:
    last = col.find({"role": role, "parent_key": parent_key}).sort("order", -1).limit(1)
    order = (next(iter(last), {}).get("order", 0) or 0) + 10
    doc = {
        "role": role, "key": _new_key(col, parent_key, role, src["label"]), "parent_key": parent_key, "type": src["type"],
        "label": src["label"], "path": src.get("path", ""), "icon": src.get("icon", "") if not parent_key else "",
        "order": order, "conditions": [dict(c) for c in src.get("conditions", [])],
        "route_patterns": list(src.get("route_patterns", [])), "is_active": src.get("is_active", True),
        "open_in": src.get("open_in", "self"), "meta": {}, "created_at": now, "updated_at": now,
    }
    col.insert_one(doc)
    return doc


def _copy_into_role(col, src: dict, role: str, now: datetime) -> dict[str, int]:
    """Put `src` (a group takes everything under it) into `role`'s menu, in the same place it has in its own
    role. Nothing is overwritten: a menu the role already has — same name for a group, same URL for a link,
    in the same place — is skipped."""
    by_key = {d["key"]: d for d in col.find({"role": src["role"]})}
    children: dict[str, list[dict]] = {}
    for d in sorted(by_key.values(), key=lambda x: x.get("order", 0)):
        if d.get("parent_key"):
            children.setdefault(d["parent_key"], []).append(d)
    chain: list[dict] = []   # the groups above the menu, top first
    k = src.get("parent_key")
    while k and k in by_key and len(chain) < MAX_DEPTH:
        chain.insert(0, by_key[k])
        k = by_key[k].get("parent_key")
    count = {"added": 0, "skipped": 0}

    def place(node: dict, parent: Optional[str]) -> None:
        if node["type"] == "group":
            same = col.find_one({"role": role, "parent_key": parent, "type": "group", "label": node["label"]})
            if same:
                count["skipped"] += 1 if node is src else 0
                target = same
            else:
                target = _clone(col, node, role, parent, now)
                count["added"] += 1
            for child in children.get(node["key"], []):
                place(child, target["key"])
        elif col.find_one({"role": role, "parent_key": parent, "type": "link", "path": node.get("path", "")}):
            count["skipped"] += 1
        else:
            _clone(col, node, role, parent, now)
            count["added"] += 1

    parent: Optional[str] = None
    for g in chain:
        same = col.find_one({"role": role, "parent_key": parent, "type": "group", "label": g["label"]})
        parent = same["key"] if same else _clone(col, {**g, "conditions": []}, role, parent, now)["key"]
    place(src, parent)
    return count


@router.post("/{menu_id}/copy")
def copy_menu(menu_id: str, body: CopyBody, _: dict = Depends(_admin)) -> dict:
    """Send one menu to other roles' menus."""
    col = _col()
    src = col.find_one({"_id": _oid(menu_id)})
    if not src:
        raise HTTPException(status_code=404, detail="Menu not found")
    targets = [r for r in dict.fromkeys(body.roles) if r in ROLES and r != src["role"]]
    if not targets:
        raise HTTPException(status_code=400, detail="Pick at least one other role.")
    now = datetime.now(timezone.utc)
    return {"copied": {role: _copy_into_role(col, src, role, now) for role in targets}}


class ImportBody(BaseModel):
    role: str          # the menu to add to
    ids: list[str]     # existing menus (from any other role) to add


@router.post("/import")
def import_menus(body: ImportBody, _: dict = Depends(_admin)) -> dict:
    """Add menus that already exist in other roles to this role — no need to create them again."""
    col = _col()
    if body.role not in ROLES:
        raise HTTPException(status_code=400, detail="Unknown role.")
    docs = [d for d in (col.find_one({"_id": _oid(i)}) for i in dict.fromkeys(body.ids)) if d and d["role"] != body.role]
    if not docs:
        raise HTTPException(status_code=400, detail="Pick at least one menu from another role.")
    picked = {d["key"] for d in docs}
    by_key = {d["key"]: d for d in col.find({"role": {"$in": list({d["role"] for d in docs})}})}

    def under_picked(d: dict) -> bool:    # a group that is picked already brings everything below it
        k = d.get("parent_key")
        while k and k in by_key:
            if k in picked:
                return True
            k = by_key[k].get("parent_key")
        return False

    now = datetime.now(timezone.utc)
    total = {"added": 0, "skipped": 0}
    for d in docs:
        if under_picked(d):
            continue
        c = _copy_into_role(col, d, body.role, now)
        total["added"] += c["added"]
        total["skipped"] += c["skipped"]
    return {"copied": total}


# declared before /{menu_id} so "reorder" is not read as an id
@router.put("/reorder")
def reorder(body: ReorderBody, _: dict = Depends(_admin)) -> dict:
    col = _col()
    docs = {str(d["_id"]): d for d in col.find({})}
    by_key = {d["key"]: d for d in docs.values()}
    new_parent: dict[str, Optional[str]] = {}
    for it in body.items:
        d = docs.get(it.id)
        if not d:
            raise HTTPException(status_code=404, detail="Menu not found")
        new_parent[d["key"]] = it.parent_key or None
    # check the tree as it will be after the move (children come along with their group)
    after = {k: {**d, "parent_key": new_parent.get(k, d.get("parent_key"))} for k, d in by_key.items()}
    children: dict[str, list[dict]] = {}
    for d in after.values():
        if d.get("parent_key"):
            children.setdefault(d["parent_key"], []).append(d)
    for it in body.items:
        d = docs[it.id]
        if not it.parent_key:
            continue
        parent = by_key.get(it.parent_key)
        if not parent or parent.get("type") != "group":
            raise HTTPException(status_code=400, detail="A submenu can only go under a group.")
        if parent.get("role") != d.get("role"):
            raise HTTPException(status_code=400, detail="A menu cannot be moved to another role's menu.")
        if _is_inside(after, it.parent_key, d["key"]):
            raise HTTPException(status_code=400, detail="A menu cannot be moved inside itself.")
        if _depth(after, d["key"]) + _height(children, d["key"]) - 1 > MAX_DEPTH:
            raise HTTPException(status_code=400, detail=f"Menus can nest only {MAX_DEPTH} levels deep.")
    now = datetime.now(timezone.utc)
    for it in body.items:
        col.update_one({"_id": docs[it.id]["_id"]}, {"$set": {"parent_key": it.parent_key or None, "order": int(it.order), "updated_at": now}})
    return {"updated": len(body.items)}


@router.put("/{menu_id}")
def update_menu(menu_id: str, body: MenuUpdate, _: dict = Depends(_admin)) -> dict:
    col = _col()
    doc = col.find_one({"_id": _oid(menu_id)})
    if not doc:
        raise HTTPException(status_code=404, detail="Menu not found")
    sets: dict[str, Any] = {}
    if body.label is not None:
        sets["label"] = body.label.strip()
    if body.path is not None and doc.get("type") == "link":
        path = _clean_path(body.path)
        if not path:
            raise HTTPException(status_code=400, detail="A link needs a URL.")
        sets["path"] = path
    if body.icon is not None and not doc.get("parent_key"):
        sets["icon"] = body.icon.strip()
    if body.route_patterns is not None and doc.get("type") == "link":
        sets["route_patterns"] = _clean_patterns(body.route_patterns)
    if body.conditions is not None:
        sets["conditions"] = _clean_conditions(body.conditions)
    if body.open_in is not None:
        if body.open_in not in OPEN_IN:
            raise HTTPException(status_code=400, detail="open_in must be self or new_tab")
        sets["open_in"] = body.open_in
    if body.is_active is not None:
        sets["is_active"] = bool(body.is_active)
    if sets:
        sets["updated_at"] = datetime.now(timezone.utc)
        col.update_one({"_id": doc["_id"]}, {"$set": sets})
    return _out(col.find_one({"_id": doc["_id"]}) or doc)


@router.delete("/{menu_id}")
def delete_menu(menu_id: str, _: dict = Depends(_admin)) -> dict:
    col = _col()
    doc = col.find_one({"_id": _oid(menu_id)})
    if not doc:
        raise HTTPException(status_code=404, detail="Menu not found")
    if doc.get("key") == "admin.admin-menus":
        raise HTTPException(status_code=400, detail="Menu Management cannot be deleted — you would lose the way back in.")
    by_key = {d["key"]: d for d in col.find({"role": doc.get("role")}, {"key": 1, "parent_key": 1})}
    inside = [k for k in by_key if _is_inside(by_key, k, doc["key"])]  # the menu and everything below it
    removed = col.delete_many({"key": {"$in": inside}}).deleted_count
    return {"deleted": removed}
