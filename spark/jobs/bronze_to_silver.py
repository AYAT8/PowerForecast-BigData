"""E2 - Traite les nouveaux fichiers Bronze et écrit les relevés en Silver Hudi."""
import sys
from hashlib import sha256

from pyspark.sql import functions as F

from common import (
    BRONZE_PATH,
    HUDI_SILVER_OPTIONS,
    SILVER_PATH,
    get_spark,
)

BRONZE_SCHEMA = "k STRING, json STRING, ingested_at TIMESTAMP"
JSON_SCHEMA = "household_id STRING, ts STRING, kwh DOUBLE, quartier STRING"
PAYLOAD_CLASS = "org.apache.hudi.common.model.DefaultHoodieRecordPayload"

HUDI_OPTIONS = {
    **HUDI_SILVER_OPTIONS,
    "hoodie.datasource.write.payload.class": PAYLOAD_CLASS,
}


def adapter_payload_silver(spark):
    """Adapte la stratégie de fusion d'une Silver déjà créée par l'ancien code."""
    jvm = spark._jvm
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
    metadata = jvm.org.apache.hadoop.fs.Path(
        SILVER_PATH.rstrip("/") + "/.hoodie"
    )

    if not metadata.getFileSystem(hadoop_conf).exists(metadata):
        return

    conf = jvm.org.apache.hudi.hadoop.fs.HadoopFSUtils.getStorageConfWithCopy(
        hadoop_conf
    )
    hudi_table = jvm.org.apache.hudi.common.table
    meta = (
        hudi_table.HoodieTableMetaClient.builder()
        .setConf(conf)
        .setBasePath(SILVER_PATH)
        .build()
    )

    payload_actuel = meta.getTableConfig().getPayloadClass()

    if payload_actuel == PAYLOAD_CLASS:
        return

    ancien_payload = (
        "org.apache.hudi.common.model."
        "OverwriteWithLatestAvroPayload"
    )

    if payload_actuel != ancien_payload:
        raise ValueError(
            f"Stratégie de fusion Silver inattendue : {payload_actuel}"
        )

    proprietes = jvm.java.util.Properties()
    proprietes.setProperty(
        "hoodie.compaction.payload.class",
        PAYLOAD_CLASS
    )

    hudi_table.HoodieTableConfig.update(
        meta.getStorage(),
        meta.getMetaPath(),
        proprietes
    )

    print(
        "Configuration Hudi mise à jour pour conserver le plus grand "
        f"ingested_at : {SILVER_PATH}"
    )


def ecrire_lot(bronze, batch_id):
    """Transforme un lot Bronze puis l'enregistre dans Hudi."""
    silver = (
        bronze
        .select(
            F.from_json("json", JSON_SCHEMA).alias("d"),
            "ingested_at"
        )
        .select("d.*", "ingested_at")
        .withColumn("ts", F.try_to_timestamp("ts"))
        .withColumn("date", F.to_date("ts"))
        .filter(
            "household_id IS NOT NULL "
            "AND length(trim(household_id)) > 0 "
            "AND ts IS NOT NULL "
            "AND ingested_at IS NOT NULL "
            "AND kwh IS NOT NULL "
            "AND kwh >= 0"
        )
        .persist()
    )

    try:
        total = silver.count()

        if total == 0:
            if not bronze.isEmpty():
                print(
                    f"Lot {batch_id} ignoré : "
                    "aucun relevé Bronze exploitable.",
                    file=sys.stderr
                )
            return

        adapter_payload_silver(bronze.sparkSession)

        (
            silver.write
            .format("hudi")
            .options(**HUDI_OPTIONS)
            .mode("append")
            .save(SILVER_PATH)
        )

        print(
            f"Lot {batch_id} : {total} relevés soumis à l'upsert Hudi.",
            flush=True
        )

    finally:
        silver.unpersist()


def main():
    spark = get_spark("bronze_to_silver", cores=2, memory="1g")

    try:
        path = spark._jvm.org.apache.hadoop.fs.Path
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

        bronze_path = path(BRONZE_PATH)
        bronze_fs = bronze_path.getFileSystem(hadoop_conf)

        # Bronze doit contenir au moins un fichier Parquet part-*.parquet.
        if not bronze_fs.globStatus(
            path(bronze_path, "part-*.parquet")
        ):
            print(
                f"ERREUR bronze_to_silver : Bronze vide à {BRONZE_PATH}. "
                "Vérifiez le flux Kafka → Bronze et attendez son premier lot.",
                file=sys.stderr
            )
            return 1

        # Une progression distincte pour chaque chemin Silver.
        destination = sha256(
            SILVER_PATH.rstrip("/").encode()
        ).hexdigest()[:16]

        checkpoint = (
            f"s3a://checkpoints/bronze_to_silver/{destination}"
        )
        commits = path(f"{checkpoint}/commits")

        reprise = bool(
            commits.getFileSystem(hadoop_conf)
            .globStatus(path(commits, "[0-9]*"))
        )

        if (
            not reprise
            and spark.read.schema(BRONZE_SCHEMA)
            .parquet(BRONZE_PATH)
            .isEmpty()
        ):
            print(
                f"ERREUR bronze_to_silver : aucun relevé dans le Bronze "
                f"à {BRONZE_PATH}.",
                file=sys.stderr
            )
            return 1

        bronze = (
            spark.readStream
            .schema(BRONZE_SCHEMA)
            .parquet(BRONZE_PATH)
        )

        query = (
            bronze.writeStream
            .foreachBatch(ecrire_lot)
            .option("checkpointLocation", checkpoint)
            .trigger(availableNow=True)
            .start()
        )

        query.awaitTermination()

        if not any(
            progress["numInputRows"]
            for progress in query.recentProgress
        ):
            print("Aucun nouveau relevé Bronze à traiter.")

        return 0

    except Exception as exc:
        print(
            f"ERREUR bronze_to_silver : {exc}",
            file=sys.stderr
        )
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())