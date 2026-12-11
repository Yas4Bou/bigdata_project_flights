"""Bronze -> Silver : lit le CSV brut sur S3, type, nettoie, met en quarantaine, ecrit en Parquet.

Lancer depuis le service vscode-pyspark d'Onyxia :
    python src/pipeline_silver.py
Les identifiants S3 temporaires sont lus dans les variables AWS_* injectees par Onyxia.
"""
import argparse
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark() -> SparkSession:
    endpoint = os.environ.get("AWS_S3_ENDPOINT") or os.environ.get("AWS_ENDPOINT_URL", "")
    endpoint = endpoint.replace("https://", "").replace("http://", "")
    return (
        SparkSession.builder
        .appName("FlightsBronzeToSilver")
        .master("local[*]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
        .getOrCreate()
    )


def main():
    bucket = os.environ.get("KUBERNETES_NAMESPACE", "user-CHANGE-ME")
    p = argparse.ArgumentParser(description="Flights : bronze -> silver (Spark)")
    p.add_argument("--bucket", default=bucket)
    p.add_argument("--input-file", default="flights/flights_sample_3mb.csv")
    args = p.parse_args()

    base = f"s3a://{args.bucket}"
    src = f"{base}/{args.input_file}"
    silver = f"{base}/flights_silver/"
    quarantine = f"{base}/flights_quarantine/"
    quality = f"{base}/flights_quality/"

    t0 = time.perf_counter()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # BRONZE : tout est lu en string (aucune perte, aucune inference), puis type explicitement
    raw = spark.read.option("header", True).csv(src)
    total_raw = raw.count()
    print(f"=== BRONZE : {src} -> {total_raw} lignes, {len(raw.columns)} colonnes")

    typed = raw.select(
        F.col("id").cast("long").alias("id"),
        F.col("year").cast("int").alias("year"),
        F.col("month").cast("int").alias("month"),
        F.col("day").cast("int").alias("day"),
        F.trim("carrier").alias("carrier"),
        F.trim("origin").alias("origin"),
        F.trim("dest").alias("dest"),
        F.col("dep_delay").cast("double").alias("dep_delay"),
        F.col("arr_delay").cast("double").alias("arr_delay"),
        F.col("air_time").cast("double").alias("air_time"),
        F.col("distance").cast("double").alias("distance"),
        F.to_timestamp("time_hour").alias("time_hour"),
        F.col("name").alias("airline_name"),
    )

    # Regles qualite : une seule raison de rejet par ligne (la premiere qui s'applique)
    reason = (
        F.when(F.col("carrier").isNull() | (F.col("carrier") == ""), "missing_carrier")
        .when(F.col("origin").isNull() | (F.col("origin") == ""), "missing_origin")
        .when(F.col("arr_delay").isNull(), "missing_arr_delay")
        .when(F.col("distance").isNull() | (F.col("distance") <= 0), "invalid_distance")
    )
    flagged = typed.withColumn("reject_reason", reason).cache()

    rejected = flagged.filter(F.col("reject_reason").isNotNull())
    kept = flagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")

    # Doublons : toutes les colonnes sauf l'id technique
    business_cols = [c for c in kept.columns if c != "id"]
    deduped = kept.dropDuplicates(business_cols)

    # Retards extremes : conserves mais signales (vols reels, pas des erreurs)
    silver_df = deduped.withColumn(
        "is_extreme_delay", (F.col("arr_delay") > 600) | (F.col("arr_delay") < -120)
    )

    n_rejected = rejected.count()
    n_kept = kept.count()
    n_silver = silver_df.count()
    n_dups = n_kept - n_silver
    n_extreme = silver_df.filter("is_extreme_delay").count()
    n_dep_null = silver_df.filter(F.col("dep_delay").isNull()).count()
    n_time_null = silver_df.filter(F.col("time_hour").isNull()).count()

    print("=== AUDIT QUALITE ===")
    rejected.groupBy("reject_reason").count().orderBy(F.desc("count")).show(truncate=False)
    print(f"Lignes brutes            : {total_raw}")
    print(f"Mises en quarantaine     : {n_rejected}")
    print(f"Doublons supprimes       : {n_dups}")
    print(f"Lignes silver            : {n_silver}")
    print(f"Retards extremes (flag)  : {n_extreme}")
    print(f"dep_delay nul (silver)   : {n_dep_null}")
    print(f"time_hour illisible      : {n_time_null}")
    assert total_raw == n_silver + n_dups + n_rejected, "Reconciliation des lignes KO"
    print("Reconciliation OK : brut = silver + doublons + quarantaine")

    silver_df.write.mode("overwrite").parquet(silver)
    rejected.write.mode("overwrite").parquet(quarantine)

    report = spark.createDataFrame(
        [
            ("raw_rows", total_raw),
            ("quarantined_rows", n_rejected),
            ("duplicates_removed", n_dups),
            ("silver_rows", n_silver),
            ("extreme_delay_flagged", n_extreme),
            ("dep_delay_null_in_silver", n_dep_null),
            ("time_hour_unparsed", n_time_null),
        ],
        ["metric", "value"],
    )
    report.coalesce(1).write.mode("overwrite").option("header", True).csv(quality)

    print(f"Silver     -> {silver}")
    print(f"Quarantine -> {quarantine}")
    print(f"Qualite    -> {quality}")
    print(f"Temps total : {time.perf_counter() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()