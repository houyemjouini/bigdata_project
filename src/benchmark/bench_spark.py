"""Alternative considered: PySpark instead of dbt + DuckDB.

Runs the same route-punctuality aggregation with Spark (local[*]) and with DuckDB on the
same file, and prints both times. Used in the report to justify rejecting Spark for 2.6 MB.

Usage (on Onyxia, Java is available):
    uv run --group spark python src/benchmark/bench_spark.py --raw data/regularite_tgv.csv
"""
import argparse
import time

import duckdb

NAMES = [f"column{i:02d}" for i in range(26)]


def run_spark(raw):
    t0 = time.perf_counter()
    from pyspark.sql import SparkSession, functions as F

    spark = SparkSession.builder.master("local[*]").appName("tgv-bench").getOrCreate()
    t_start = time.perf_counter() - t0

    t1 = time.perf_counter()
    df = (spark.read.option("header", True).option("sep", ";").option("quote", '"')
          .option("escape", '"').option("multiLine", True).csv(raw).toDF(*NAMES))
    run = F.col("column05").cast("int") - F.coalesce(F.col("column06").cast("int"), F.lit(0))
    late = F.col("column12").cast("int")
    df = df.where((run > 0) & (late <= run) & (F.col("column03") != "0"))
    res = (df.groupBy("column02", "column03")
             .agg((100 * (1 - F.sum(F.col("column12").cast("int")) / F.sum(run))).alias("punctuality"))
             .orderBy("punctuality").limit(5).collect())
    t_query = time.perf_counter() - t1
    spark.stop()
    return t_start, t_query, res


def run_duckdb(raw):
    t0 = time.perf_counter()
    con = duckdb.connect()
    res = con.execute(f"""
        select column02, column03,
               100 * (1 - sum(try_cast(column12 as int))
                      / sum(try_cast(column05 as int) - coalesce(try_cast(column06 as int), 0))) as p
        from read_csv('{raw}', delim=';', header=true, quote='"', escape='"',
                      all_varchar=true, names={NAMES})
        where try_cast(column05 as int) - coalesce(try_cast(column06 as int), 0) > 0
          and try_cast(column12 as int) <= try_cast(column05 as int) - coalesce(try_cast(column06 as int), 0)
          and column03 <> '0'
        group by all order by p limit 5""").fetchall()
    return time.perf_counter() - t0, res


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", required=True)
    a = p.parse_args()

    s_start, s_query, s_res = run_spark(a.raw)
    d_total, d_res = run_duckdb(a.raw)

    print(f"\n{'engine':<10}{'startup (s)':>13}{'query (s)':>12}{'total (s)':>12}")
    print(f"{'spark':<10}{s_start:>13.2f}{s_query:>12.2f}{s_start + s_query:>12.2f}")
    print(f"{'duckdb':<10}{0:>13.2f}{d_total:>12.2f}{d_total:>12.2f}")
    same = [(r[0], r[1]) for r in s_res] == [(r[0], r[1]) for r in d_res]
    print("\nworst route (spark) :", s_res[0][0], "->", s_res[0][1], round(s_res[0][2], 4))
    print("worst route (duckdb):", d_res[0][0], "->", d_res[0][1], round(d_res[0][2], 4))
    print("same top-5 routes in both engines:", same)


if __name__ == "__main__":
    main()
