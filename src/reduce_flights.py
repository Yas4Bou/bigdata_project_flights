import argparse
from pathlib import Path
import pandas as pd


def main():
    parser = argparse.ArgumentParser(
        description="Réduit le dataset flights.csv à une taille cible (entre 1 Mo et 5 Mo)."
    )
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Chemin vers le fichier flights.csv original (~41,8 Mo)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/flights_sample_3mb.csv"),
        help="Chemin du fichier CSV réduit de sortie",
    )
    parser.add_argument(
        "--n-rows",
        type=int,
        default=18000,
        help="Nombre de lignes à tirer (à ajuster si besoin pour viser ~3 Mo)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Graine aléatoire pour garantir la reproductibilité",
    )
    args = parser.parse_args()

    df = pd.read_csv(args.input, low_memory=False)
    n_rows = min(args.n_rows, len(df))
    sampled_df = df.sample(n=n_rows, random_state=args.seed)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    sampled_df.to_csv(args.output, index=False)

    size_bytes = args.output.stat().st_size
    size_mb = size_bytes / (1024 * 1024)
    print(f"Lignes extraites : {len(sampled_df)} / {len(df)}")
    print(f"Taille du fichier : {size_mb:.2f} Mo ({size_bytes} octets)")
    if not (1.0 <= size_mb <= 5.0):
        print("ATTENTION : la taille n'est pas comprise entre 1 Mo et 5 Mo !")


if __name__ == "__main__":
    main()