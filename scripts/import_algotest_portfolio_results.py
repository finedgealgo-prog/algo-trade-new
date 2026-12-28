"""
scripts/import_algotest_portfolio_results.py
────────────────────────────────────────────
Stores an AlgoTest *portfolio backtest response* (the JSON AlgoTest returns when a portfolio is backtested)
per imported entry time, so Crypto → Strategy combined results use AlgoTest's own, fresher trades for them.

  python3 scripts/import_algotest_portfolio_results.py /path/same-stra.json

Each results[] item has item_id = the AlgoTest strategy id (strategy_scan_algotest_map.strategy_id), which maps
back to the pick (jobId|time|day) it was imported from. Stored in `strategy_scan_pick_results`:
  _id = "<user>:<pick_id>", trades (= trade_wise_results, same format as strategy_scan_results.trades), summary,
  first_date / last_date, source_file, imported_at.
GET /crypto/strategy-scan/jobs/{id}/results?picks=… returns these instead of the scan's trades for those picks.
Re-running with a newer file replaces them.
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services import strategy_time_scan as scan  # noqa: E402

COLL = "strategy_scan_pick_results"


def main(path: str) -> None:
    data = json.loads(Path(path).read_text())
    rows = data.get("results") or []
    db = scan._db()
    by_strategy: dict[str, list[dict]] = {}
    for m in db["strategy_scan_algotest_map"].find({}):
        by_strategy.setdefault(str(m.get("strategy_id")), []).append(m)
    now = datetime.now(timezone.utc).isoformat()
    saved, skipped = 0, []
    for r in rows:
        sid = str(r.get("item_id"))
        res = r.get("results") or {}
        trades = res.get("trade_wise_results") or []
        maps = by_strategy.get(sid)
        if r.get("status") != "completed" or not trades or not maps:
            skipped.append((sid, r.get("status"), len(trades), "not mapped" if not maps else ""))
            continue
        dates = [int(t[0]) for t in trades]
        for m in maps:
            db[COLL].replace_one({"_id": f"{m['user_id']}:{m['pick_id']}"}, {
                "_id": f"{m['user_id']}:{m['pick_id']}", "user_id": m["user_id"], "pick_id": m["pick_id"],
                "job_id": m["job_id"], "time": m["time"], "day": m["day"], "strategy_id": sid,
                "name": m.get("name"), "trades": trades, "summary": res.get("summary") or {},
                "first_date": min(dates), "last_date": max(dates),
                "source_file": Path(path).name, "imported_at": now,
            }, upsert=True)
            saved += 1
    print(f"stored {saved} pick result(s) from {len(rows)} strategies; skipped {len(skipped)}")
    for s in skipped:
        print("  skipped", s)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
