"""
scripts/import_crypto_x.py
──────────────────────────
Loads the Crypto X live-results workbook into Mongo for Crypto → Daily Report.

  python3 scripts/import_crypto_x.py "/path/Crypto X Live Results (10K 1x results).xlsx"

  crypto_x_meta  {_id:"main", name, capital, base_capital, lot_multiplier, note, source_file, imported_at}
                 — the "parent" row: ₹ deployed, the 1X base and the multiplier the daily numbers are on
  crypto_x_daily {date, pnl, ret_pct, month}   — "Daily PnL" sheet, one row per day (upsert by date)
  crypto_x_monthly {month, pnl, roi_pct, btc_pct} — "Monthly Summary" sheet

Re-running refreshes everything from the file.
"""
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import openpyxl  # noqa: E402

from shared.db.mongo import get_mongo  # noqa: E402


def main(path: str) -> None:
    wb = openpyxl.load_workbook(path, data_only=True)
    db = get_mongo().raw

    daily = []
    for r in wb["Daily PnL"].iter_rows(min_row=2, values_only=True):
        if isinstance(r[0], datetime) and r[2] is not None:
            daily.append({"date": r[0].strftime("%Y-%m-%d"), "month": r[1], "pnl": round(float(r[2]), 2), "ret_pct": round(float(r[3] or 0) * 100, 4)})

    monthly, capital, note = [], 0.0, ""
    for r in wb["Monthly Summary"].iter_rows(values_only=True):
        if isinstance(r[0], datetime):
            monthly.append({"month": r[0].strftime("%Y-%m"), "pnl": float(r[1]), "roi_pct": round(float(r[2]) * 100, 4), "btc_pct": round(float(r[3] or 0) * 100, 4)})
        elif r[0] == "Initial Capital":
            pass
        elif isinstance(r[0], (int, float)) and capital == 0 and r[0] >= 1000 and isinstance(r[1], (int, float)):
            capital = float(r[0])
        elif isinstance(r[0], str) and r[0].startswith("Running on"):
            note = r[0]
    m = re.search(r"([\d.]+)X capital.*?1X base = ₹([\d,]+)", note)
    multiplier = float(m.group(1)) if m else 1.0
    base = float(m.group(2).replace(",", "")) if m else capital
    capital = capital or base * multiplier

    db.crypto_x_meta.update_one({"_id": "main"}, {"$set": {
        "name": "Crypto X", "capital": capital, "base_capital": base, "lot_multiplier": multiplier,
        "note": note, "source_file": Path(path).name, "imported_at": datetime.now(timezone.utc),
        "first_date": daily[0]["date"], "last_date": daily[-1]["date"], "total_pnl": round(sum(d["pnl"] for d in daily), 2),
    }}, upsert=True)
    for d in daily:
        db.crypto_x_daily.update_one({"date": d["date"]}, {"$set": d}, upsert=True)
    for mo in monthly:
        db.crypto_x_monthly.update_one({"month": mo["month"]}, {"$set": mo}, upsert=True)
    print(f"capital ₹{capital:,.0f} · base ₹{base:,.0f} · {multiplier:g}× · {len(daily)} days · {len(monthly)} months")


if __name__ == "__main__":
    main(sys.argv[1])
