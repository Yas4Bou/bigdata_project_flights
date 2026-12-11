"""Connexion DuckDB -> S3 Onyxia avec les identifiants AWS_* ACTUELS (secret temporaire, non persiste).

Usage en module :   from s3_duckdb import connect, bucket
Usage direct    :   python3 src/s3_duckdb.py     (controle de la quarantaine)
"""
import os

import duckdb


def bucket() -> str:
    return os.environ["KUBERNETES_NAMESPACE"]


def connect() -> duckdb.DuckDBPyConnection:
    endpoint = os.environ.get("AWS_S3_ENDPOINT") or os.environ.get("AWS_ENDPOINT_URL", "")
    endpoint = endpoint.replace("https://", "").replace("http://", "").rstrip("/")
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""
        CREATE OR REPLACE TEMPORARY SECRET s3_now (
            TYPE S3,
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
            SESSION_TOKEN '{os.environ["AWS_SESSION_TOKEN"]}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path',
            USE_SSL true,
            REGION 'us-east-1'
        )
        """
    )
    return con


if __name__ == "__main__":
    con = connect()
    b = bucket()
    print("=== Quarantaine : dep_delay nul ou non ? ===")
    print(
        con.sql(
            f"""
            SELECT reject_reason, dep_delay IS NULL AS dep_delay_nul, count(*) AS nb
            FROM read_parquet('s3://{b}/flights_quarantine/*.parquet')
            GROUP BY ALL ORDER BY nb DESC
            """
        )
    )
    print("=== Silver : nombre de lignes ===")
    print(con.sql(f"SELECT count(*) AS nb FROM read_parquet('s3://{b}/flights_silver/*.parquet')"))