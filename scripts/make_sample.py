"""
Préparation et échantillonnage des données de consommation électrique.

Sources :
- Small LCL Data : fichiers CSV LCL-June2015v2_*.csv
- informations_households.csv : métadonnées des foyers

Colonnes sources :
- LCLid
- DateTime
- KWH/hh (per half hour)

Fonctionnement :
- Sélection aléatoire de N foyers avec une seed configurable.
- Conservation de tous les relevés des foyers sélectionnés.
- Association de Acorn_grouped à la colonne quartier.
- Suppression des doublons sur (household_id, ts).
- Tri chronologique global avant export.

Exemple :
python scripts/make_sample.py --n 200 --seed 42
"""

import argparse
import random
import sqlite3
import sys
from pathlib import Path

import pandas as pd


# ============================================================
# Configuration
# ============================================================

ROOT_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = ROOT_DIR / "data"
SOURCE_DIR = DATA_DIR / "Small LCL Data"
METADATA_FILE = DATA_DIR / "informations_households.csv"

DEFAULT_OUTPUT = DATA_DIR / "dataset_sample.csv"

SOURCE_COLUMNS = [
    "LCLid",
    "DateTime",
    "KWH/hh (per half hour)",
]

START_DATE = "2012-10-01 00:00:00"
END_DATE = "2012-12-31 23:59:59"

SQLITE_BATCH_SIZE = 10000


# ============================================================
# Arguments
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description="Préparation et échantillonnage des relevés électriques."
    )

    parser.add_argument(
        "--n",
        type=int,
        default=200,
        help="Nombre de foyers à sélectionner."
    )

    parser.add_argument(
        "--full",
        action="store_true",
        help="Traiter tous les foyers."
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Graine aléatoire."
    )

    parser.add_argument(
        "--output",
        type=str,
        default=str(DEFAULT_OUTPUT),
        help="Fichier CSV de sortie."
    )

    parser.add_argument(
        "--chunksize",
        type=int,
        default=100000,
        help="Nombre de lignes lues par bloc."
    )

    return parser.parse_args()


# ============================================================
# Fichiers sources
# ============================================================

def get_source_files():

    if not SOURCE_DIR.exists():
        raise FileNotFoundError(
            f"Dossier source introuvable : {SOURCE_DIR}"
        )

    files = sorted(
        SOURCE_DIR.glob("LCL-June2015v2_*.csv")
    )

    if not files:
        raise FileNotFoundError(
            f"Aucun fichier CSV trouvé dans {SOURCE_DIR}"
        )

    print(f"Nombre de fichiers sources : {len(files)}")

    return files


# ============================================================
# Métadonnées
# ============================================================

def load_metadata():

    if not METADATA_FILE.exists():
        raise FileNotFoundError(
            f"Fichier introuvable : {METADATA_FILE}"
        )

    metadata = pd.read_csv(
        METADATA_FILE,
        dtype={"LCLid": "string"}
    )

    metadata.columns = metadata.columns.str.strip()

    required = ["LCLid", "Acorn_grouped"]

    missing = [
        column for column in required
        if column not in metadata.columns
    ]

    if missing:
        raise ValueError(
            f"Colonnes manquantes dans les métadonnées : {missing}"
        )

    metadata = metadata[required].copy()

    metadata["LCLid"] = metadata["LCLid"].str.strip()

    metadata["Acorn_grouped"] = (
        metadata["Acorn_grouped"]
        .astype("string")
        .str.strip()
    )

    if metadata["LCLid"].duplicated().any():
        raise ValueError(
            "Identifiants LCLid en double dans les métadonnées."
        )

    if metadata["Acorn_grouped"].isna().any():
        raise ValueError(
            "Certaines catégories Acorn_grouped sont manquantes."
        )

    if (metadata["Acorn_grouped"] == "").any():
        raise ValueError(
            "Certaines catégories Acorn_grouped sont vides."
        )

    metadata = metadata.rename(
        columns={
            "LCLid": "household_id",
            "Acorn_grouped": "quartier"
        }
    )

    print(
        f"Métadonnées chargées : {len(metadata)} foyers"
    )

    return metadata


# ============================================================
# Lecture des fichiers CSV
# ============================================================

def read_source_chunks(file_path, chunksize):

    # On ne met pas usecols ici :
    # les noms des colonnes peuvent contenir des espaces.

    for chunk in pd.read_csv(
        file_path,
        dtype={
            "LCLid": "string",
            "DateTime": "string"
        },
        chunksize=chunksize
    ):

        # Normalisation des noms des colonnes
        chunk.columns = chunk.columns.str.strip()

        missing = [
            column for column in SOURCE_COLUMNS
            if column not in chunk.columns
        ]

        if missing:
            raise ValueError(
                f"Colonnes manquantes dans {file_path.name} : {missing}"
            )

        yield chunk[SOURCE_COLUMNS]


# ============================================================
# Sélection des foyers
# ============================================================

def select_households(files, chunksize, n, seed):

    print("\nPremière passe : sélection des foyers...")

    household_ids = set()

    start = pd.Timestamp(START_DATE)
    end = pd.Timestamp(END_DATE)

    for index, file_path in enumerate(files, start=1):

        print(
            f"Analyse : {index}/{len(files)} fichiers - "
            f"{file_path.name}"
        )

        for chunk in read_source_chunks(file_path, chunksize):

            chunk["LCLid"] = chunk["LCLid"].str.strip()

            chunk["DateTime"] = pd.to_datetime(
                chunk["DateTime"],
                errors="coerce"
            )

            valid = chunk[
                chunk["DateTime"].between(start, end)
            ]

            household_ids.update(
                valid["LCLid"].dropna().tolist()
            )

    household_ids = sorted(household_ids)

    if not household_ids:
        raise ValueError(
            "Aucun foyer trouvé dans la période demandée."
        )

    if n <= 0:
        raise ValueError(
            "Le nombre de foyers doit être supérieur à zéro."
        )

    if n > len(household_ids):
        print(
            f"Attention : seulement {len(household_ids)} foyers disponibles."
        )
        n = len(household_ids)

    generator = random.Random(seed)

    selected = set(
        generator.sample(household_ids, n)
    )

    print(f"\nFoyers disponibles : {len(household_ids)}")
    print(f"Foyers sélectionnés : {len(selected)}")

    return selected


# ============================================================
# Création de la base SQLite
# ============================================================

def create_database(connection):

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS readings (
            household_id TEXT NOT NULL,
            ts TEXT NOT NULL,
            kwh REAL NOT NULL,
            quartier TEXT NOT NULL,
            PRIMARY KEY (household_id, ts)
        )
        """
    )

    connection.commit()


# ============================================================
# Préparation des données
# ============================================================

def prepare_chunk(chunk, metadata, selected_households):

    result = chunk.copy()

    # Les noms ont déjà été normalisés dans read_source_chunks()
    result = result.rename(
        columns={
            "LCLid": "household_id",
            "DateTime": "ts",
            "KWH/hh (per half hour)": "kwh"
        }
    )

    result["household_id"] = (
        result["household_id"]
        .astype("string")
        .str.strip()
    )

    result["ts"] = pd.to_datetime(
        result["ts"],
        errors="coerce"
    )

    result["kwh"] = pd.to_numeric(
        result["kwh"],
        errors="coerce"
    )

    start = pd.Timestamp(START_DATE)
    end = pd.Timestamp(END_DATE)

    result = result[
        result["ts"].between(start, end)
    ]

    result = result.dropna(
        subset=["household_id", "ts", "kwh"]
    )

    if selected_households is not None:

        result = result[
            result["household_id"].isin(selected_households)
        ]

    if result.empty:
        return result

    # Ajouter les catégories des foyers
    result = result.merge(
        metadata,
        on="household_id",
        how="left",
        validate="many_to_one"
    )

    # Ne pas inventer de quartier
    missing_quartier = result["quartier"].isna()

    if missing_quartier.any():

        missing_ids = (
            result.loc[missing_quartier, "household_id"]
            .drop_duplicates()
            .tolist()
        )

        raise ValueError(
            "Métadonnées manquantes pour les foyers : "
            + ", ".join(missing_ids[:10])
        )

    result = result[
        ["household_id", "ts", "kwh", "quartier"]
    ].copy()

    # Correction de l'erreur SQLite Timestamp
    result["ts"] = result["ts"].dt.strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    return result


# ============================================================
# Insertion dans SQLite
# ============================================================

def insert_chunk(connection, result):

    if result.empty:
        return 0

    rows = result[
        ["household_id", "ts", "kwh", "quartier"]
    ].itertuples(
        index=False,
        name=None
    )

    connection.executemany(
        """
        INSERT OR IGNORE INTO readings
        (household_id, ts, kwh, quartier)
        VALUES (?, ?, ?, ?)
        """,
        rows
    )

    return len(result)


# ============================================================
# Traitement des fichiers
# ============================================================

def process_files(
    files,
    metadata,
    selected_households,
    connection,
    chunksize
):

    print("\nDeuxième passe : préparation des relevés...")

    total_processed = 0

    for index, file_path in enumerate(files, start=1):

        print(
            f"Traitement : {index}/{len(files)} fichiers - "
            f"{file_path.name}"
        )

        for chunk in read_source_chunks(file_path, chunksize):

            result = prepare_chunk(
                chunk,
                metadata,
                selected_households
            )

            if result.empty:
                continue

            processed = insert_chunk(
                connection,
                result
            )

            total_processed += processed

        connection.commit()

    unique_count = connection.execute(
        "SELECT COUNT(*) FROM readings"
    ).fetchone()[0]

    duplicate_count = total_processed - unique_count

    print("\nTraitement terminé.")

    print(f"Lignes valides traitées : {total_processed:,}")
    print(f"Relevés uniques conservés : {unique_count:,}")
    print(f"Doublons ignorés : {duplicate_count:,}")

    return unique_count


# ============================================================
# Export CSV
# ============================================================

def export_csv(connection, output_path):

    output_path = Path(output_path)

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    print("\nExport du fichier CSV...")

    query = """
        SELECT household_id, ts, kwh, quartier
        FROM readings
        ORDER BY ts ASC, household_id ASC
    """

    first_chunk = True
    exported_rows = 0

    for dataframe in pd.read_sql_query(
        query,
        connection,
        chunksize=SQLITE_BATCH_SIZE
    ):

        dataframe.to_csv(
            output_path,
            mode="w" if first_chunk else "a",
            index=False,
            header=first_chunk,
            encoding="utf-8"
        )

        exported_rows += len(dataframe)
        first_chunk = False

        print(
            f"Exportation : {exported_rows:,} lignes",
            end="\r"
        )

    if first_chunk:

        pd.DataFrame(
            columns=[
                "household_id",
                "ts",
                "kwh",
                "quartier"
            ]
        ).to_csv(
            output_path,
            index=False,
            encoding="utf-8"
        )

    print(f"\nFichier exporté : {output_path}")
    print(f"Nombre de relevés : {exported_rows:,}")


# ============================================================
# Fonction principale
# ============================================================

def main():

    args = parse_args()

    if args.chunksize <= 0:
        raise ValueError(
            "--chunksize doit être supérieur à zéro."
        )

    files = get_source_files()

    metadata = load_metadata()

    if args.full:

        selected_households = None

        print(
            "\nMode complet : tous les foyers seront traités."
        )

    else:

        selected_households = select_households(
            files=files,
            chunksize=args.chunksize,
            n=args.n,
            seed=args.seed
        )

    connection = sqlite3.connect(":memory:")

    try:

        create_database(connection)

        process_files(
            files=files,
            metadata=metadata,
            selected_households=selected_households,
            connection=connection,
            chunksize=args.chunksize
        )

        export_csv(
            connection,
            args.output
        )

        print(
            "\nPréparation des données terminée avec succès."
        )

    finally:

        connection.close()


# ============================================================
# Exécution
# ============================================================

if __name__ == "__main__":

    try:
        main()

    except Exception as error:

        print(
            f"\nERREUR : {error}",
            file=sys.stderr
        )

        sys.exit(1)
