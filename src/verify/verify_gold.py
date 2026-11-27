"""Independent verification of the gold result.

The gold table is produced by dbt + DuckDB (SQL). Here the same figures are recomputed
from the RAW bronze CSV with the Python standard library only (csv module, no DuckDB,
no dbt), following the same written rules. DuckDB is only used to read the gold Parquet.

Usage:
    python src/verify/verify_gold.py --raw data/regularite_tgv.csv \
        --gold output/gold/route_punctuality.parquet [--top 3]
Exit code 0 = every compared figure matches, 1 = mismatch.
"""
import argparse
import csv
import re
import sys
from collections import defaultdict
from datetime import datetime

import duckdb

# column positions in the SNCF file (0-based)
MONTH, SERVICE, DEP, ARR, PLANNED, CANCELLED, LATE_ARR = 0, 1, 2, 3, 5, 6, 12


def norm(text):
    return re.sub(r"\s+", " ", (text or "").strip()).upper()


def to_int(text):
    try:
        return int((text or "").strip())
    except ValueError:
        return None


def load_valid_rows(raw_path):
    """Apply the silver rules: valid month, station, counts, at least one train run,
    late <= run, and one row per month/route (first valid row kept)."""
    seen, rows, read = set(), [], 0
    with open(raw_path, encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f, delimiter=";", quotechar='"')
        next(reader)  # header
        for r in reader:
            read += 1
            try:
                month = datetime.strptime(r[MONTH].strip() + "-01", "%Y-%m-%d").date()
            except ValueError:
                continue
            dep, arr, service = norm(r[DEP]), norm(r[ARR]), norm(r[SERVICE])
            if dep in ("", "0") or arr in ("", "0"):
                continue
            planned, late = to_int(r[PLANNED]), to_int(r[LATE_ARR])
            cancelled = to_int(r[CANCELLED]) or 0
            if planned is None or late is None:
                continue
            run = planned - cancelled
            if run <= 0 or late > run:
                continue
            key = (month, service, dep, arr)
            if key in seen:
                continue
            seen.add(key)
            rows.append((service, dep, arr, run, late))
    return read, rows


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True, help="local copy of the bronze CSV")
    p.add_argument("--gold", required=True, help="gold route_punctuality Parquet (local path or s3://)")
    p.add_argument("--top", type=int, default=3, help="number of worst routes to compare")
    a = p.parse_args()

    read, rows = load_valid_rows(a.raw)
    per_route = defaultdict(lambda: [0, 0, 0])  # months, run, late
    for service, dep, arr, run, late in rows:
        t = per_route[(service, dep, arr)]
        t[0] += 1
        t[1] += run
        t[2] += late

    con = duckdb.connect()
    if a.gold.startswith("s3://"):
        con.execute("INSTALL httpfs; LOAD httpfs;")
    gold = con.execute(
        f"""select service, departure_station, arrival_station, months_observed,
                   trains_run, late_arrival_trains, punctuality_pct
            from read_parquet('{a.gold}')
            where worst_rank is not null order by worst_rank limit {a.top}"""
    ).fetchall()
    totals = con.execute(
        f"select sum(trains_run), sum(late_arrival_trains) from read_parquet('{a.gold}')"
    ).fetchone()

    ok = True
    print(f"Raw rows read (python csv): {read}  valid rows: {len(rows)}\n")
    print(f"{'route':<55}{'metric':<16}{'gold (dbt)':>14}{'python':>14}  check")
    for service, dep, arr, months, run, late, pct in gold:
        m, r, l = per_route[(service, dep, arr)]
        mine = 100.0 * (1 - l / r) if r else float("nan")
        name = f"{dep} -> {arr} ({service})"
        for metric, g, v in (("months", months, m), ("trains_run", run, r),
                             ("late_arrival", late, l), ("punctuality_%", pct, mine)):
            same = abs(float(g) - float(v)) < 1e-9
            ok &= same
            print(f"{name:<55}{metric:<16}{g:>14.4f}{v:>14.4f}  {'OK' if same else 'MISMATCH'}")
    tr = sum(t[1] for t in per_route.values())
    tl = sum(t[2] for t in per_route.values())
    for metric, g, v in (("total trains_run", totals[0], tr), ("total late", totals[1], tl)):
        same = int(g) == int(v)
        ok &= same
        print(f"{'ALL ROUTES':<55}{metric:<16}{g:>14}{v:>14}  {'OK' if same else 'MISMATCH'}")

    print("\nVERIFICATION", "PASSED" if ok else "FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
