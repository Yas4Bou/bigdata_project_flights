"""Benchmark : meme agregation (origin x carrier) avec pandas, DuckDB et Spark sur le Silver.

    python3 src/bench.py                # x1 et x100 (silver replique 100 fois)
    python3 src/bench.py --scales 1 10 100
Le Silver est copie en local (/tmp/bench) pour comparer les moteurs a armes egales (hors latence S3).
Chaque mesure : mediane de 3 executions ; Spark : demarrage de session mesure a part.
"""
import argparse
import os
import statistics
import subprocess
import time

import duckdb
import pandas as pd

AGG_SQL = """
    SELECT origin, carrier, count(*) nb_flights, avg(dep_delay) avg_dep_delay, avg(arr_delay) avg_arr_delay,
           median(arr_delay) median_arr_delay, 100.0*avg((arr_delay>=15)::INT) pct_delayed_15min, avg(distance) avg_distance
    FROM read_parquet('{path}') GROUP BY origin, carrier
"""


def run_duckdb(path):
    return duckdb.execute(AGG_SQL.format(path=path)).df()


def run_pandas(path):
    df = pd.read_parquet(path, columns=["origin", "carrier", "dep_delay", "arr_delay", "distance"])
    df["late"] = (df["arr_delay"] >= 15) * 100.0
    return df.groupby(["origin", "carrier"]).agg(
        nb_flights=("arr_delay", "size"), avg_dep_delay=("dep_delay", "mean"), avg_arr_delay=("arr_delay", "mean"),
        median_arr_delay=("arr_delay", "median"), pct_delayed_15min=("late", "mean"), avg_distance=("distance", "mean"),
    ).reset_index()


def make_runner_spark():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    t0 = time.perf_counter()
    spark = (SparkSession.builder.master("local[*]").appName("bench").config("spark.driver.memory", "1g")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    startup = time.perf_counter() - t0

    def run(path):
        d = spark.read.parquet(path)
        return d.groupBy("origin", "carrier").agg(
            F.count("*").alias("nb_flights"), F.avg("dep_delay"), F.avg("arr_delay"),
            F.expr("percentile(arr_delay, 0.5)"), F.avg((F.col("arr_delay") >= 15).cast("int")) * 100, F.avg("distance"),
        ).collect()

    return run, startup, spark


def timeit(fn, path, n=3):
    times = []
    for _ in range(n):
        t = time.perf_counter()
        fn(path)
        times.append(time.perf_counter() - t)
    return statistics.median(times), times[0]


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scales", type=int, nargs="+", default=[1, 100])
    ap.add_argument("--silver-local", default=None, help="dossier local du silver (sinon sync depuis S3)")
    a = ap.parse_args()

    base = "/tmp/bench"
    os.makedirs(base, exist_ok=True)
    silver_dir = a.silver_local
    if not silver_dir:
        silver_dir = f"{base}/silver"
        subprocess.run(["aws", "s3", "sync", f"s3://{os.environ['KUBERNETES_NAMESPACE']}/flights_silver/", silver_dir,
                        "--only-show-errors"], check=True)

    spark_run, spark_startup, spark = make_runner_spark()
    rows = []
    for s in a.scales:
        path = f"{base}/silver_x{s}.parquet"
        duckdb.execute(f"COPY (SELECT t.* FROM read_parquet('{silver_dir}/*.parquet') t, range({s}) r) TO '{path}' (FORMAT PARQUET)")
        n = duckdb.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
        size = os.path.getsize(path) / 1024 / 1024
        for name, fn in (("pandas", run_pandas), ("duckdb", run_duckdb), ("spark", spark_run)):
            med, first = timeit(fn, path)
            rows.append((s, n, size, name, med, first))
    spark.stop()

    print(f"\n=== BENCHMARK (agregation origin x carrier, 3 executions, Spark startup = {spark_startup:.1f} s) ===")
    print(f"{'echelle':>8} {'lignes':>10} {'Mo':>7} {'moteur':>8} {'mediane (s)':>12} {'1ere exec (s)':>14}")
    for s, n, size, name, med, first in rows:
        print(f"{'x'+str(s):>8} {n:>10} {size:>7.1f} {name:>8} {med:>12.3f} {first:>14.3f}")
