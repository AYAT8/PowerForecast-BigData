
"""E1 - Envoi des relevés de consommation vers Kafka par blocs."""

import json
import os
import time

import pandas as pd
from kafka import KafkaProducer


# Configuration
TOPIC = os.getenv("KAFKA_TOPIC", "releves_compteurs")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

CSV_PATH = os.getenv(
    "CSV_PATH",
    "/data/dataset_sample.csv"
)

CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "10000"))
PRODUCER_RATE = float(os.getenv("PRODUCER_RATE", "0"))

REQUIRED_COLUMNS = [
    "household_id",
    "ts",
    "kwh",
    "quartier"
]


# Validation de la configuration
if CHUNK_SIZE <= 0:
    raise ValueError("CHUNK_SIZE doit être supérieur à zéro.")

if PRODUCER_RATE < 0:
    raise ValueError("PRODUCER_RATE ne peut pas être négatif.")

if not os.path.isfile(CSV_PATH):
    raise FileNotFoundError(
        f"Fichier CSV introuvable : {CSV_PATH}"
    )


# Initialisation Kafka
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(
        value,
        allow_nan=False
    ).encode("utf-8"),
    acks="all",
    retries=5
)


# Compteurs
total_sent = 0
total_invalid = 0

start_time = time.perf_counter()
last_send_time = None
previous_chunk_last_ts = None


try:
    print(f"Fichier CSV : {CSV_PATH}", flush=True)
    print(f"Broker Kafka : {BOOTSTRAP}", flush=True)
    print(f"Topic Kafka : {TOPIC}", flush=True)
    print(f"Taille des blocs : {CHUNK_SIZE}", flush=True)

    if PRODUCER_RATE > 0:
        print(
            f"Débit configuré : {PRODUCER_RATE} messages/seconde",
            flush=True
        )
    else:
        print("Limitation de débit désactivée.", flush=True)

    # Lecture progressive du CSV
    for chunk in pd.read_csv(
        CSV_PATH,
        chunksize=CHUNK_SIZE,
        dtype={
            "household_id": "string",
            "quartier": "string"
        }
    ):

        # Vérification des colonnes
        missing_columns = [
            column
            for column in REQUIRED_COLUMNS
            if column not in chunk.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Colonnes manquantes : {missing_columns}"
            )

        initial_rows = len(chunk)

        # Nettoyage des données
        chunk["household_id"] = (
            chunk["household_id"].str.strip()
        )

        chunk["quartier"] = (
            chunk["quartier"].str.strip()
        )

        chunk["kwh"] = pd.to_numeric(
            chunk["kwh"],
            errors="coerce"
        )

        chunk["ts"] = pd.to_datetime(
            chunk["ts"],
            errors="coerce"
        )

        # Suppression des lignes invalides
        chunk = chunk.dropna(
            subset=REQUIRED_COLUMNS
        )

        chunk = chunk[
            (chunk["household_id"] != "")
            & (chunk["quartier"] != "")
        ]

        total_invalid += initial_rows - len(chunk)

        if chunk.empty:
            continue

        # Tri chronologique du bloc
        chunk = chunk.sort_values(
            "ts",
            kind="stable"
        )

        # Vérification du tri entre les blocs
        first_ts = chunk["ts"].iloc[0]
        last_ts = chunk["ts"].iloc[-1]

        if (
            previous_chunk_last_ts is not None
            and first_ts < previous_chunk_last_ts
        ):
            raise ValueError(
                "Le fichier CSV n'est pas trié chronologiquement "
                "entre deux blocs."
            )

        previous_chunk_last_ts = last_ts

        # Conversion de la date en texte JSON
        chunk["ts"] = chunk["ts"].dt.strftime(
            "%Y-%m-%d %H:%M:%S"
        )

        # Préparation et envoi des messages
        futures = []

        for record in chunk[REQUIRED_COLUMNS].to_dict("records"):

            # Limitation facultative du débit
            if PRODUCER_RATE > 0 and last_send_time is not None:
                interval = 1.0 / PRODUCER_RATE

                elapsed = (
                    time.perf_counter() - last_send_time
                )

                if elapsed < interval:
                    time.sleep(interval - elapsed)

            # Envoi avec household_id comme clé Kafka
            future = producer.send(
                TOPIC,
                key=str(record["household_id"]),
                value=record
            )

            futures.append(future)
            last_send_time = time.perf_counter()

        # Confirmation des envois
        producer.flush()

        for future in futures:
            future.get(timeout=30)

        total_sent += len(futures)

        print(
            f"Messages envoyés : {total_sent:,} | "
            f"Lignes invalides : {total_invalid:,}",
            flush=True
        )

    # Résultat final
    elapsed_time = time.perf_counter() - start_time

    print("\n========== INGESTION TERMINÉE ==========")
    print(f"Messages envoyés : {total_sent:,}")
    print(f"Lignes invalides ignorées : {total_invalid:,}")
    print(f"Durée : {elapsed_time:.2f} secondes")

    if elapsed_time > 0:
        throughput = total_sent / elapsed_time

        print(
            f"Débit moyen : {throughput:.2f} messages/seconde"
        )

finally:
    producer.close()
    print("Kafka Producer fermé.", flush=True)
