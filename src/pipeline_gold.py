"""Silver -> Gold avec DuckDB (SQL), lecture et ecriture directement sur S3.

    python3 src/gold.py
Sorties : s3://<bucket>/flights_gold/delay_by_origin_carrier/data.parquet
          s3://<bucket>/flights_gold/delay_by_month/data.parquet
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

GOLD_QUERIES = {
    "delay_by_origin_carrier": """
        SELECT origin, carrier, any_value(airline_name) AS airline_name,
               count(*)                                          AS nb_flights,
               round(avg(dep_delay), 2)                          AS avg_dep_delay,
               round(avg(arr_delay), 2)                          AS avg_arr_delay,
               round(median(arr_delay), 2)                       AS median_arr_delay,
               round(100.0 * avg((arr_delay >= 15)::INT), 2)     AS pct_delayed_15min,
               round(avg(distance), 1)                           AS avg_distance
        FROM silver
        GROUP BY origin, carrier
        ORDER BY nb_flights DESC, origin, carrier
    """,
    "delay_by_month": """
        SELECT year, month,
               count(*)                                          AS nb_flights,
               round(avg(arr_delay), 2)                          AS avg_arr_delay,
               round(100.0 * avg((arr_delay >= 15)::INT), 2)     AS pct_delayed_15min
        FROM silver
        GROUP BY year, month
        ORDER BY year, month
    """,
}


def build_gold(con, silver_glob: str, gold_base: str) -> None:
    con.execute(f"CREATE OR REPLACE VIEW silver AS SELECT * FROM read_parquet('{silver_glob}')")
    for name, sql in GOLD_QUERIES.items():
        out = f"{gold_base}/{name}/data.parquet"
        con.execute(f"COPY ({sql}) TO '{out}' (FORMAT PARQUET)")
        n = con.execute(f"SELECT count(*) FROM read_parquet('{out}')").fetchone()[0]
        print(f"Gold '{name}' : {n} lignes -> {out}")


if __name__ == "__main__":
    from s3_duckdb import bucket, connect

    b = bucket()
    t0 = time.perf_counter()
    con = connect()
    build_gold(con, f"s3://{b}/flights_silver/*.parquet", f"s3://{b}/flights_gold")
    print(con.sql(f"SELECT * FROM read_parquet('s3://{b}/flights_gold/delay_by_origin_carrier/data.parquet') LIMIT 10"))
    print(f"Temps total : {time.perf_counter() - t0:.2f} s")
