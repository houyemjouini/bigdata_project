"""Measurements used to justify the technical choices in the report.

1. CSV vs Parquet: file size and time of the same gold-like query in DuckDB.
2. Scale test: the same comparison on a dataset 100 times larger (rows replicated),
   to support the "what if the data were 100x bigger" section.

Usage:
    python src/benchmark/bench_formats.py --raw data/regularite_tgv.csv [--scale 100] [--runs 5]
Results are printed and written to output/benchmarks/formats.csv
"""
import argparse
import csv
import os
import statistics
import tempfile
import time

import duckdb

READ_CSV = "read_csv('{p}', delim=';', header=true, quote='\"', escape='\"', all_varchar=true)"
QUERY = """
    select column02 as dep, column03 as arr,
           100 * (1 - sum(try_cast(column12 as int))
                  / sum(try_cast(column05 as int) - coalesce(try_cast(column06 as int), 0))) as punctuality
    from {src}
    group by all order by punctuality limit 5
"""


def timed(con, sql, runs):
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        con.execute(sql).fetchall()
        times.append(time.perf_counter() - t0)
    return statistics.median(times)


def renamed(src):
    # positional names column00..column25 so that the query works on any copy of the file
    names = [f"column{i:02d}" for i in range(26)]
    return f"(select * from {src[:-1]}, names={names}))"


def measure(con, label, csv_path, workdir, runs):
    pq = os.path.join(workdir, f"{label}.parquet")
    con.execute(f"copy (select * from {renamed(READ_CSV.format(p=csv_path))}) to '{pq}' (format parquet)")
    t_csv = timed(con, QUERY.format(src=renamed(READ_CSV.format(p=csv_path))), runs)
    t_pq = timed(con, QUERY.format(src=f"read_parquet('{pq}')"), runs)
    rows = con.execute(f"select count(*) from read_parquet('{pq}')").fetchone()[0]
    return [
        (label, "csv", rows, os.path.getsize(csv_path), round(t_csv, 4)),
        (label, "parquet", rows, os.path.getsize(pq), round(t_pq, 4)),
    ]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    p.add_argument("--scale", type=int, default=100)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--out", default="output/benchmarks/formats.csv")
    a = p.parse_args()

    con = duckdb.connect()
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        results += measure(con, "x1", a.raw, tmp, a.runs)
        if a.scale > 1:
            big_csv = os.path.join(tmp, f"x{a.scale}.csv")
            con.execute(
                f"copy (select r.* from {READ_CSV.format(p=a.raw)} r, range({a.scale})) "
                f"to '{big_csv}' (header, delimiter ';')"
            )
            results += measure(con, f"x{a.scale}", big_csv, tmp, a.runs)

    print(f"\nDuckDB {duckdb.__version__}, median of {a.runs} runs")
    print(f"{'dataset':<8}{'format':<9}{'rows':>12}{'size (MB)':>12}{'query (s)':>12}")
    for label, fmt, rows, size, t in results:
        print(f"{label:<8}{fmt:<9}{rows:>12}{size / 1e6:>12.2f}{t:>12.4f}")

    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["dataset", "format", "rows", "size_bytes", "median_query_s"])
        w.writerows(results)
    print(f"\nwritten to {a.out}")


if __name__ == "__main__":
    main()
