"""Verification INDEPENDANTE du Gold : on recalcule tout avec pandas depuis le CSV brut
(sans Spark ni DuckDB pour le calcul) et on compare ligne a ligne avec le Gold sur S3.

    python3 src/verify_gold.py
"""
import os
import subprocess
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def expected_from_raw(raw_csv: str):
    df = pd.read_csv(raw_csv, low_memory=False)
    n_raw = len(df)
    for c in ("carrier", "origin"):
        df[c] = df[c].astype("string").str.strip()
    df = df[df["carrier"].notna() & (df["carrier"] != "") & df["origin"].notna() & (df["origin"] != "")]
    df = df[df["arr_delay"].notna() & df["distance"].notna() & (df["distance"] > 0)]
    cols = [c for c in df.columns if c != "id"]
    df = df.drop_duplicates(subset=cols)
    g = df.groupby(["origin", "carrier"]).agg(
        nb_flights=("arr_delay", "size"),
        avg_dep_delay=("dep_delay", "mean"),
        avg_arr_delay=("arr_delay", "mean"),
        median_arr_delay=("arr_delay", "median"),
        pct_delayed_15min=("arr_delay", lambda s: (s >= 15).mean() * 100),
        avg_distance=("distance", "mean"),
    ).reset_index()
    return n_raw, len(df), g


def compare(expected: pd.DataFrame, gold: pd.DataFrame, tol: float = 0.011) -> int:
    m = expected.merge(gold, on=["origin", "carrier"], how="outer", suffixes=("_pd", "_gold"), indicator=True)
    assert (m["_merge"] == "both").all(), f"Couples (origin, carrier) differents :\n{m[m['_merge'] != 'both']}"
    assert (m["nb_flights_pd"] == m["nb_flights_gold"]).all(), "nb_flights differe"
    for c in ("avg_dep_delay", "avg_arr_delay", "median_arr_delay", "pct_delayed_15min", "avg_distance"):
        diff = (m[c + "_pd"] - m[c + "_gold"]).abs().max()
        print(f"  {c:<18} ecart max pandas vs gold : {diff:.4f}")
        assert diff <= (0.11 if c == "avg_distance" else tol), f"{c} differe (ecart {diff})"
    return len(m)


if __name__ == "__main__":
    from s3_duckdb import bucket, connect

    b = bucket()
    raw = "/tmp/flights_raw_check.csv"
    subprocess.run(["aws", "s3", "cp", f"s3://{b}/flights/flights_sample_3mb.csv", raw, "--only-show-errors"], check=True)
    n_raw, n_clean, expected = expected_from_raw(raw)

    con = connect()
    gold = con.execute(f"SELECT * FROM read_parquet('s3://{b}/flights_gold/delay_by_origin_carrier/data.parquet')").df()
    by_month = con.execute(f"SELECT sum(nb_flights) FROM read_parquet('s3://{b}/flights_gold/delay_by_month/data.parquet')").fetchone()[0]

    print("=== VERIFICATION INDEPENDANTE (pandas depuis le CSV brut vs Gold DuckDB) ===")
    print(f"Lignes brutes : {n_raw} | lignes apres nettoyage pandas : {n_clean}")
    n = compare(expected, gold)
    assert int(gold["nb_flights"].sum()) == n_clean, "somme nb_flights != lignes nettoyees"
    assert int(by_month) == n_clean, "delay_by_month ne totalise pas les lignes nettoyees"
    print(f"{n} couples (origin, carrier) identiques ; total vols = {n_clean} dans les deux tables gold")
    print("VERIFICATION REUSSIE")

