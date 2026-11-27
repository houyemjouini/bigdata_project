"""Print the quality report and the gold answer, reading the Parquet outputs directly
(local folder or S3). Used for the evidence screenshots.

Usage: python src/scripts/show_results.py [quality|gold|yearly]
Reads TGV_OUT_PREFIX and, for S3, the Onyxia AWS_* variables and TGV_S3_ENDPOINT.
"""
import os
import sys

import duckdb

prefix = os.environ["TGV_OUT_PREFIX"]
con = duckdb.connect()
if prefix.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        """create secret onyxia (type s3, key_id ?, secret ?, session_token ?,
           endpoint ?, region ?, url_style 'path')""",
        [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
         os.environ.get("AWS_SESSION_TOKEN", ""), os.environ["TGV_S3_ENDPOINT"],
         os.environ.get("AWS_DEFAULT_REGION", "us-east-1")],
    )

QUERIES = {
    "quality": f"select * from read_parquet('{prefix}/quality/quality_report.parquet')",
    "gold": f"""
        select worst_rank, departure_station, arrival_station, months_observed,
               round(punctuality_pct, 2) as punctuality_pct,
               round(avg_arrival_delay_min, 1) as avg_delay_min,
               round(late_over_15_pct, 1) as late_15_pct, dominant_delay_cause
        from read_parquet('{prefix}/gold/route_punctuality.parquet')
        where worst_rank <= 10 order by worst_rank""",
    "yearly": f"""
        select y.departure_station, y.arrival_station, y.year,
               round(y.punctuality_pct, 2) as punctuality_pct,
               round(y.change_vs_previous_year_pts, 2) as change_pts
        from read_parquet('{prefix}/gold/route_yearly.parquet') y
        join read_parquet('{prefix}/gold/route_punctuality.parquet') g
          using (service, departure_station, arrival_station)
        where g.worst_rank <= 3 order by g.worst_rank, y.year""",
}

what = sys.argv[1] if len(sys.argv) > 1 else "gold"
con.sql(QUERIES[what]).show(max_rows=60, max_width=200)
