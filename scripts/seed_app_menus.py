"""
seed_app_menus.py
─────────────────
Seeds the `app_menus` collection (stock_data DB): every menu the web app shows, for every kind
of login, so the menus can be served from the database instead of being hard-coded in
algo-admin_2 src/layout/navItems.ts.

    python3 scripts/seed_app_menus.py              # insert the missing menus (never overwrites edits)
    python3 scripts/seed_app_menus.py --force      # also reset existing menus to the seed values
    python3 scripts/seed_app_menus.py --preview investor   # print the tree one role would see
    python3 scripts/seed_app_menus.py --preview user --flags eod_score_enabled=true

Roles: admin, subadmin, user, investor_annual_return, investor_profit_sharing. (An investor login follows
one plan; each plan has its own menu — the investor seed below is written once and stored for both.)
Every role has its OWN menu tree (Menu Management shows one tab per role): a menu that several
roles share is stored once per role, so editing / reordering one role's menu never touches another's.

Document shape (one document per menu node per role; the tree is built from parent_key):

  role           "admin" | "subadmin" | "user" | "investor" — whose menu this node is in
                 (admin = user_details.is_admin; subadmin/investor = user_details.role; else "user")
  key            unique, stable code, "<role>.<group>.<item>"  (never changes, even when moved)
  parent_key     key of the parent group (same role), null = top-level menu
  type           "group" (has children, no page of its own)  |  "link" (opens `path`)
  label          text shown in the menu
  path           page the link opens ("" for a group)
  route_patterns extra routes that belong to this menu — used to keep it highlighted and to let the
                 route guard allow the page. Dynamic ids are written as :param, e.g.
                 "/scanner/portfolio/detailPortfolio/:strategyId". The path itself is matched too.
  icon           lucide-react icon name (top-level menus only)
  order          sort position among siblings (steps of 10, so a menu can be slotted in between)
  conditions     extra checks — ALL must pass:
                 {"source": "scanner_access", "key": "eod_score_enabled", "equals": true}
                 `source` names where the value comes from (scanner_access = GET /scanner/access/me).
  is_active      false hides the menu everywhere without deleting it
  open_in        "self" | "new_tab"
  meta           free-form extras (badge text, tooltip...)
  created_at / updated_at

Rules for turning nodes into a menu: take the role's nodes, keep a node if is_active and its
conditions pass; a group with no visible child disappears; siblings are sorted by `order`.
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from features.mongo_data import MongoData  # noqa: E402

COLLECTION = "app_menus"
ALL = ["admin", "subadmin", "user", "investor_annual_return", "investor_profit_sharing"]
# an investor login follows one plan (investor_ledger: annual_income / profit_sharing) and each plan has its own menu
INVESTOR_ROLES = ["investor_annual_return", "investor_profit_sharing"]
USERISH = ["subadmin", "user"]          # the full product menu (investors get a curated subset)
MGR = ["admin", "subadmin"]


def group(key, label, icon, order, roles, **kw):
    return dict(key=key, parent_key=None, type="group", label=label, path="", icon=icon, order=order, roles=roles, **kw)


def top(key, label, icon, path, order, roles, **kw):
    """A top-level menu that is itself a link."""
    return dict(key=key, parent_key=None, type="link", label=label, path=path, icon=icon, order=order, roles=roles, **kw)


def item(parent, slug, label, path, order, roles, **kw):
    return dict(key=f"{parent}.{slug}", parent_key=parent, type="link", label=label, path=path, icon="", order=order, roles=roles, **kw)


def scanner_flag(flag):
    # investors see this scanner page only when the admin switched it on (global or their own)
    return [{"roles": ["investor"], "source": "scanner_access", "key": flag, "equals": True}]


NODES: list[dict] = []
add = NODES.append
ext = NODES.extend

# ── investor-only top-level pages (order 1-3 puts them ahead of the shared menus) ──────────────
add(top("pnl-analysis", "PnL Analysis", "BarChart3", "/crypto/pnl-analysis", 1, ["investor"]))
add(top("positions", "Positions", "Briefcase", "/algotest-positions", 2, ["investor"]))
add(top("my-investment", "My Investment", "Wallet", "/my-investment", 3, ["investor"]))

# ── Dashboard ───────────────────────────────────────────────────────────────────────────────────
add(group("dashboard", "Dashboard", "LayoutDashboard", 10, USERISH))
ext([item("dashboard", "ecommerce", "Ecommerce", "/dashboard", 10, USERISH),
     item("dashboard", "stocks", "Stocks", "/stocks", 20, USERISH)])

# ── Simulator ───────────────────────────────────────────────────────────────────────────────────
add(group("simulator", "Simulator", "LineChart", 20, USERISH))
ext([item("simulator", "simulator", "Simulator", "/simulator/simulator", 10, USERISH),
     item("simulator", "builder", "Builder", "/simulator/paper-trade-new", 20, USERISH),
     item("simulator", "portfolio", "Portfolio", "/simulator/portfolio-new", 30, USERISH),
     item("simulator", "webhook-strategies", "Webhook Strategies", "/simulator/paper-trade", 40, USERISH),
     item("simulator", "live-positions", "Live Positions", "/simulator/positions", 50, USERISH),
     item("simulator", "open-interest", "Open Interest", "/simulator/open-interest", 60, USERISH),
     item("simulator", "hall-of-fame", "Hall of Fame", "/simulator/hall-of-fame", 70, USERISH)])

# ── Crypto (investors only get Strategy Backtest; sub-admins also get Backtest Upload) ─────────
add(group("crypto", "Crypto", "Bitcoin", 30, ["subadmin", "user", "investor"]))
ext([item("crypto", "algo", "Algo", "/crypto/algo/strategy", 10, USERISH),
     item("crypto", "chart", "Chart", "/crypto/chart", 15, USERISH),
     item("crypto", "simulator", "Simulator", "/simulator/crypto", 20, USERISH),
     item("crypto", "builder", "Builder", "/simulator/crypto", 30, USERISH),
     item("crypto", "backtest", "Backtest", "/simulator/crypto-backtest-new", 40, USERISH),
     item("crypto", "portfolio", "Portfolio", "/simulator/crypto-portfolio-new", 50, USERISH),
     item("crypto", "webhook-strategies", "Webhook Strategies", "/simulator/crypto", 60, USERISH),
     item("crypto", "live-positions", "Live Positions", "/simulator/crypto-live-positions", 70, USERISH),
     item("crypto", "open-interest", "Open Interest", "/simulator/crypto-open-interest", 80, USERISH),
     item("crypto", "straddle-chart", "Straddle Chart", "/simulator/crypto-straddle-chart", 90, USERISH),
     item("crypto", "pnl-analysis", "PnL Analysis", "/crypto/pnl-analysis", 100, USERISH),
     item("crypto", "daily-report", "Daily Report", "/crypto/daily-report", 105, USERISH),
     item("crypto", "strategy-backtest", "Strategy Backtest", "/crypto/strategy-backtest", 110, ["subadmin", "user", "investor"]),
     item("crypto", "strategy", "Strategy", "/crypto/strategy", 120, USERISH),
     item("crypto", "algotest-accounts", "AlgoTest Accounts", "/crypto/algotest-accounts", 130, USERISH),
     item("crypto", "backtest-upload", "Backtest Upload", "/crypto/backtest-upload", 140, ["subadmin"])])

# ── Algo Trade ──────────────────────────────────────────────────────────────────────────────────
add(group("algo-trade", "Algo Trade", "Activity", 40, USERISH))
ext([item("algo-trade", "live-trade", "Live Trade", "/live-trade", 10, USERISH),
     item("algo-trade", "fast-forward", "Fast Forward", "/fast-forward", 20, USERISH),
     item("algo-trade", "fast-forward-2", "Fast Forward 2.0", "/fast-forward_2", 30, USERISH),
     item("algo-trade", "algo-trade-2", "Algo Trade 2.0", "/algo-trade_2", 40, USERISH),
     item("algo-trade", "algotest-positions", "AlgoTest Positions", "/algotest-positions", 50, USERISH),
     item("algo-trade", "forward-test", "Forward Test", "/forward-test", 60, USERISH),
     item("algo-trade", "strategy", "Strategy", "/algo/strategy", 70, USERISH),
     item("algo-trade", "portfolio", "Portfolio", "/algo/portfolios", 80, USERISH),
     item("algo-trade", "my-brokers", "My Brokers", "/broker-setup", 90, USERISH)])

add(top("broker-setup", "Broker Setup", "PlugZap", "/broker-setup", 50, USERISH))

# ── finEdge Scanner ─────────────────────────────────────────────────────────────────────────────
# investors: the group needs the scanner switch (global + their own); EOD Score / Portfolio need their own flag
add(group("scanner", "finEdge Scanner", "ScanSearch", 60, ["admin", "subadmin", "user", "investor"],
          conditions=[{"roles": ["investor"], "source": "scanner_access", "key": "menu_enabled", "equals": True}]))
ext([
    item("scanner", "eod-score", "EOD Score", "/scanner/eod-score", 10, ["subadmin", "user", "investor"],
         conditions=scanner_flag("eod_score_enabled")),
    item("scanner", "bees-ratio", "Bees Ratio", "/scanner/bees-ratio", 20, USERISH),
    item("scanner", "portfolio", "Portfolio", "/scanner/portfolio", 30, ["subadmin", "user", "investor"],
         conditions=scanner_flag("portfolio_menu_enabled"),
         route_patterns=["/scanner/portfolio/detailPortfolio/:strategyId", "/scanner/portfolio/combainedDetailPortfolio/:strategyId"]),
    item("scanner", "backtest", "Backtest", "/scanner/backtest", 40, ["subadmin", "user", "investor"],
         route_patterns=["/scanner/backtest/:strategyId"]),
    item("scanner", "multi-strategy", "Multi Strategy", "/scanner/multi-strategy", 50, USERISH),
    item("scanner", "combained-backtest", "Combained Backtest", "/scanner/combained-backtest", 60, USERISH),
    item("scanner", "fundamentals", "Fundamentals", "/scanner/fundamentals", 70, USERISH),
    item("scanner", "sync-status", "Sync Status", "/scanner/sync-status", 80, MGR),
])

# ── Signal ──────────────────────────────────────────────────────────────────────────────────────
add(group("signal", "Signal", "Activity", 70, USERISH))
ext([item("signal", "full-chart", "Full Chart", "/simulator/full-chart", 10, USERISH),
     item("signal", "signal-chart", "Signal Chart", "/simulator/signal-chart", 20, USERISH),
     item("signal", "quantman", "quantman", "/signal/quantman", 30, USERISH),
     item("signal", "strategy", "Strategy", "/signal/strategy", 40, USERISH),
     item("signal", "neostock", "Neostock", "/signal/neostock", 50, USERISH),
     item("signal", "fno-historical", "F&O Historical", "/signal/fno-historical", 60, USERISH)])

# ── Analyse ─────────────────────────────────────────────────────────────────────────────────────
add(group("analyse", "Analyse", "Search", 80, USERISH))
ext([item("analyse", "option-chain", "Option Chain", "/option-chain", 10, USERISH),
     item("analyse", "terminal", "Terminal", "/analyse/terminal", 20, USERISH),
     item("analyse", "chart", "Chart", "/analyse", 30, USERISH),
     item("analyse", "strangle-daily", "Strangle Daily", "/analyse/strangle-daily", 40, USERISH)])

# ── Plans & Credits ─────────────────────────────────────────────────────────────────────────────
add(group("plans-credits", "Plans & Credits", "Layers", 90, USERISH))
ext([item("plans-credits", "simulator", "Simulator", "/plan/simulator", 10, USERISH),
     item("plans-credits", "crypto", "Crypto", "/plan/crypto", 20, USERISH),
     item("plans-credits", "simulator-tv", "Simulator TV", "/plan/simulator-tv", 30, USERISH),
     item("plans-credits", "algo-trade", "AlgoTrade Plan", "/plan/algo-trade", 40, USERISH)])

# ── Admin menu (replaces the product menu for an admin login) ───────────────────────────────────
A = ["admin"]
add(top("admin-dashboard", "Dashboard", "LayoutDashboard", "/admin/dashboard", 100, A))
add(group("admin-users", "User Details", "Users", 110, A))
ext([item("admin-users", "user-list", "User List", "/admin/users", 10, A),
     item("admin-users", "create-user", "Create User", "/admin/create-user", 20, A)])
add(top("admin-telegram", "Send Telegram Message", "Send", "/admin/telegram-message", 120, A))
add(top("admin-prewarm", "Chain Prewarm Config", "Database", "/admin/prewarm-config", 130, A))
add(top("admin-subscription-plans", "Subscription Plans", "Layers", "/admin/subscription-plans", 140, A,
        route_patterns=["/admin/subscription-plans/:planId"]))
add(top("admin-active-subscriptions", "Active Subscriptions", "UserCheck", "/admin/subscriptions", 150, A))
add(top("admin-feature-plans", "Feature Plans", "Sparkles", "/admin/feature-plans", 160, A))
add(top("admin-pricing-plans", "Pricing Plans", "Tag", "/admin/pricing-plans", 170, A))
add(top("admin-monitors", "Monitors", "Activity", "/admin/monitors", 180, A))
add(top("admin-virtual-trade", "Virtual Trade", "Zap", "/admin/virtual-trade", 190, A))
add(top("admin-menus", "Menu Management", "ListTree", "/admin/menus", 195, A))  # the editor for this collection

# ── Investors (admin + sub-admin manage investor logins) ────────────────────────────────────────
add(group("investors", "Investors", "Users", 900, MGR))
ext([item("investors", "investors", "Investors", "/investors", 10, MGR),
     item("investors", "history", "Investor History", "/investors/history", 20, MGR),
     item("investors", "api-accounts", "API Accounts", "/investors/accounts", 30, MGR),
     item("investors", "algotest-accounts", "AlgoTest Accounts", "/crypto/algotest-accounts", 40, MGR),
     item("investors", "scanner-config", "finEdge Scanner Config", "/investors/scanner-config", 50, MGR)])

DEFAULTS = {"is_active": True, "open_in": "self", "conditions": [], "route_patterns": [], "meta": {}}


def expand() -> list[dict]:
    """NODES lists which roles share a menu; the database holds one independent copy per role."""
    out = []
    for n in NODES:
        for base in n["roles"]:
            targets = INVESTOR_ROLES if base == "investor" else [base]   # "investor" in NODES = both plans
            for role in targets:
                out.append(_node_for(n, base, role))
    return out


def _node_for(n: dict, base: str, role: str) -> dict:
    d = {k: v for k, v in n.items() if k != "roles"}
    d["role"] = role
    d["key"] = f"{role}.{n['key']}"
    d["parent_key"] = f"{role}.{n['parent_key']}" if n["parent_key"] else None
    d["conditions"] = [
        {"source": c["source"], "key": c["key"], "equals": c["equals"]}
        for c in n.get("conditions", []) if not c.get("roles") or base in c["roles"]
    ]
    return d


def seed(force: bool) -> None:
    col = MongoData()._db[COLLECTION]
    col.create_index("key", unique=True, name="key_uq")
    col.create_index([("parent_key", 1), ("order", 1)], name="parent_order")
    col.create_index([("role", 1), ("parent_key", 1), ("order", 1)], name="role_parent_order")
    nodes = expand()
    keys = [n["key"] for n in nodes]
    assert len(keys) == len(set(keys)), "duplicate menu keys"
    parents = {n["key"] for n in nodes if n["type"] == "group"}
    assert all(n["parent_key"] in parents or n["parent_key"] is None for n in nodes), "unknown parent_key"
    now = datetime.now(timezone.utc)
    added = updated = 0
    for n in nodes:
        doc = {**DEFAULTS, **n}
        if col.find_one({"key": n["key"]}, {"_id": 1}) is None:
            col.insert_one({**doc, "created_at": now, "updated_at": now})
            added += 1
        elif force:
            col.update_one({"key": n["key"]}, {"$set": {**doc, "updated_at": now}})
            updated += 1
    print(f"{COLLECTION}: {added} added, {updated} reset, {col.count_documents({})} total")


def build_tree(role: str, flags: dict[str, bool]) -> list[dict]:
    """Reference implementation of the rules in the module docstring (the API will mirror it)."""
    docs = list(MongoData()._db[COLLECTION].find({"role": role, "is_active": True}).sort("order", 1))

    def visible(d: dict) -> bool:
        return all(flags.get(c["key"], False) == c.get("equals", True) for c in d.get("conditions", []))

    kids: dict[str, list[dict]] = {}
    for d in docs:
        if visible(d):
            kids.setdefault(d.get("parent_key") or "", []).append(d)
    def build(parent: str) -> list[dict]:
        out = []
        for d in kids.get(parent, []):
            if d["type"] == "group":
                children = build(d["key"])
                if children:  # a group with nothing visible inside disappears
                    out.append({**d, "children": children})
            else:
                out.append(d)
        return out

    return build("")


def preview(role: str, flags_arg: str) -> None:
    flags = {k: v.lower() == "true" for k, v in (p.split("=") for p in flags_arg.split(",") if p)}
    print(f"menu for role={role} flags={flags}")
    for m in build_tree(role, flags):
        print(f"  {m['label']}" + (f"  → {m['path']}" if m["type"] == "link" else ""))
        def walk(nodes, pad):
            for c in nodes:
                print(f"{pad}- {c['label']}" + (f"  → {c['path']}" if c["type"] == "link" else ""))
                walk(c.get("children", []), pad + "    ")
        walk(m.get("children", []), "      ")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="reset existing menus to the seed values")
    ap.add_argument("--preview", choices=ALL, help="print the menu a role would see")
    ap.add_argument("--flags", default="menu_enabled=true", help="scanner_access flags, k=v,k=v (for --preview)")
    a = ap.parse_args()
    if a.preview:
        preview(a.preview, a.flags)
    else:
        seed(a.force)
