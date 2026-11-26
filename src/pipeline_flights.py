import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FlightsDelayPipeline")
        .master("local[*]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser(description="Pipeline PySpark sur flights_sample_3mb.csv")
    parser.add_argument(
        "--input",
        default="data/flights_sample_3mb.csv",
        help="Chemin d'entrée (local ou s3a://...)"
    )
    parser.add_argument(
        "--output",
        default="output_preview/flights_delay_by_origin_carrier",
        help="Chemin de sortie du dataset final (local ou s3a://...)"
    )
    args = parser.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    df_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(args.input)
    )

    total_raw = df_raw.count()
    print(f"=== AUDIT QUALITÉ (ENTRÉE: {args.input}) ===")
    print(f"Nombre total de lignes brutes : {total_raw}")
    print(f"Nombre de colonnes : {len(df_raw.columns)}")

    # Audit des valeurs nulles / manquantes sur les colonnes d'analyse
    null_stats = df_raw.select([
        F.count(F.when(F.col(c).isNull(), c)).alias(c)
        for c in ["carrier", "origin", "dest", "dep_delay", "arr_delay", "distance"]
    ]).collect()[0].asDict()
    print("Valeurs nulles par colonne clé :", null_stats)

    # Exemple de lignes avec arr_delay nul ou extrême (ex: > 600 min ou < -120 min)
    anomalies_df = df_raw.filter(
        F.col("carrier").isNull()
        | F.col("origin").isNull()
        | F.col("arr_delay").isNull()
        | (F.col("arr_delay") > 600)
        | (F.col("arr_delay") < -120)
    )
    nb_anomalies = anomalies_df.count()
    print(f"Lignes présentant un null ou un retard extrême (|arr_delay| > seuil) : {nb_anomalies}")
    anomalies_df.select("id", "year", "month", "day", "carrier", "origin", "dest", "dep_delay", "arr_delay").show(5, truncate=False)

    # Nettoyage : on conserve les lignes exploitables pour l'analyse des retards à l'arrivée
    df_clean = (
        df_raw
        .filter(
            F.col("carrier").isNotNull()
            & F.col("origin").isNotNull()
            & F.col("arr_delay").isNotNull()
        )
        .dropDuplicates()
    )

    total_clean = df_clean.count()
    removed_rows = total_raw - total_clean
    print(f"Lignes conservées après nettoyage : {total_clean} (lignes écartées : {removed_rows})")

    # Dataset final : agrégation par aéroport d'origine et compagnie aérienne
    df_final = (
        df_clean
        .withColumn("is_delayed_15", F.when(F.col("arr_delay") >= 15, 1).otherwise(0))
        .groupBy("origin", "carrier")
        .agg(
            F.count("*").alias("nb_flights"),
            F.round(F.avg("dep_delay"), 2).alias("avg_dep_delay"),
            F.round(F.avg("arr_delay"), 2).alias("avg_arr_delay"),
            F.round(F.expr("percentile_approx(arr_delay, 0.5)"), 2).alias("median_arr_delay"),
            F.round(F.avg("is_delayed_15") * 100, 2).alias("pct_delayed_15min"),
            F.round(F.avg("distance"), 1).alias("avg_distance")
        )
        .orderBy(F.desc("nb_flights"))
    )

    print("=== APERÇU DU DATASET FINAL (TOP 15) ===")
    df_final.show(15, truncate=False)

    # Écriture du jeu de données final
    df_final.coalesce(1).write.mode("overwrite").option("header", True).csv(args.output)
    print(f"Dataset final écrit dans : {args.output}")

    spark.stop()


if __name__ == "__main__":
    main()