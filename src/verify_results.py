import glob
import pandas as pd

raw_path = "data/flights_sample_3mb.csv"
processed_files = glob.glob("output_preview/flights_delay_by_origin_carrier/*.csv")
assert len(processed_files) > 0, "Aucun fichier CSV trouvé dans output_preview/flights_delay_by_origin_carrier"

df_raw = pd.read_csv(raw_path)
df_proc = pd.read_csv(processed_files[0])

# Contrôle indépendant sur un couple (origin, carrier) : EWR + UA
target_origin, target_carrier = "EWR", "UA"
sub = df_raw[
    (df_raw["origin"] == target_origin)
    & (df_raw["carrier"] == target_carrier)
    & (df_raw["arr_delay"].notna())
]

expected_flights = len(sub)
expected_avg_arr = round(sub["arr_delay"].mean(), 2)
expected_pct_15 = round((sub["arr_delay"] >= 15).mean() * 100, 2)

row_proc = df_proc[
    (df_proc["origin"] == target_origin) & (df_proc["carrier"] == target_carrier)
].iloc[0]

print("=== VÉRIFICATION INDÉPENDANTE (PANDAS vs PYSPARK) ===")
print(f"Couple testé : {target_origin} / {target_carrier}")
print(f"nb_flights        -> PySpark: {row_proc['nb_flights']} | Pandas: {expected_flights}")
print(f"avg_arr_delay     -> PySpark: {row_proc['avg_arr_delay']} | Pandas: {expected_avg_arr}")
print(f"pct_delayed_15min -> PySpark: {row_proc['pct_delayed_15min']} | Pandas: {expected_pct_15}")

assert int(row_proc["nb_flights"]) == expected_flights
assert float(row_proc["avg_arr_delay"]) == expected_avg_arr
assert float(row_proc["pct_delayed_15min"]) == expected_pct_15
print("VÉRIFICATION RÉUSSIE : les résultats concordent à l'identique.")