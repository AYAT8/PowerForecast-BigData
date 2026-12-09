"""E2 - Contrôle la Silver Hudi et permet de consulter un instant passé."""
import argparse
import math
import os
import sys

from pyspark.sql import functions as F

from common import SILVER_PATH, get_spark

COLONNES = (
    "household_id",
    "ts",
    "kwh",
    "quartier",
    "date",
    "ingested_at",
)


def verifier(silver, max_kwh):
    kwh = F.col("kwh")
    quartier = F.col("quartier")

    stats = silver.agg(
        F.count("*").alias("total"),
        F.count(
            F.when(kwh.isNull() | (kwh < 0), 1)
        ).alias("kwh_invalides"),
        F.count(
            F.when(F.isnan(kwh) | (F.abs(kwh) > max_kwh), 1)
        ).alias("kwh_aberrants"),
        F.count(
            F.when(
                quartier.isNull() | quartier.rlike(r"^\s*$"),
                1
            )
        ).alias("quartiers_manquants"),
    ).first()

    doublons = (
        silver
        .groupBy("household_id", "ts")
        .count()
        .filter("count > 1")
        .count()
    )

    jours_en_exces = (
        silver
        .groupBy("household_id", "date")
        .count()
        .filter("count > 48")
        .count()
    )

    print(f"Lignes Silver : {stats.total}")

    erreurs = []

    if stats.total == 0:
        erreurs.append("Silver est vide")

    if stats.kwh_invalides:
        erreurs.append(
            f"{stats.kwh_invalides} valeurs kWh nulles ou négatives"
        )

    if stats.kwh_aberrants:
        erreurs.append(
            f"{stats.kwh_aberrants} valeurs kWh aberrantes "
            f"(NaN ou |kWh| > {max_kwh:g})"
        )

    if stats.quartiers_manquants:
        erreurs.append(
            f"{stats.quartiers_manquants} relevés avec un quartier manquant"
        )

    if doublons:
        erreurs.append(
            f"{doublons} clés (household_id, ts) en doublon"
        )

    if jours_en_exces:
        erreurs.append(
            f"{jours_en_exces} couples (foyer, date) "
            "avec plus de 48 relevés"
        )

    if erreurs:
        for erreur in erreurs:
            print(f"ÉCHEC QUALITÉ : {erreur}", file=sys.stderr)
        return 1

    print("Contrôle qualité OK")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--as-of",
        metavar="INSTANT",
        help="affiche la Silver à cet instant Hudi"
    )
    mode.add_argument(
        "--list-commits",
        action="store_true",
        help="liste les commits Hudi récents"
    )

    args = parser.parse_args()

    spark = get_spark("quality_check", cores=1, memory="512m")

    try:
        if args.list_commits:
            jvm = spark._jvm
            conf = (
                jvm.org.apache.hudi.hadoop.fs.HadoopFSUtils
                .getStorageConfWithCopy(
                    spark.sparkContext._jsc.hadoopConfiguration()
                )
            )

            meta = (
                jvm.org.apache.hudi.common.table.HoodieTableMetaClient
                .builder()
                .setConf(conf)
                .setBasePath(SILVER_PATH)
                .build()
            )

            commits = (
                meta.getActiveTimeline()
                .getCommitsTimeline()
                .filterCompletedInstants()
            )
            instants = commits.getInstants()

            print("Commits récents (du plus récent au plus ancien) :")

            for index in range(
                instants.size() - 1,
                max(-1, instants.size() - 11),
                -1
            ):
                print(instants.get(index).getTimestamp())

            return 0

        reader = spark.read.format("hudi")

        if args.as_of:
            snapshot = (
                reader
                .option("as.of.instant", args.as_of)
                .load(SILVER_PATH)
                .select(*COLONNES)
            )

            print(
                f"Silver à l'instant {args.as_of} : "
                f"{snapshot.count()} relevés"
            )
            snapshot.orderBy(
                "household_id",
                "ts"
            ).show(20, truncate=False)

            return 0

        max_kwh = float(
            os.getenv("MAX_KWH_PAR_RELEVE", "20")
        )

        if not math.isfinite(max_kwh) or max_kwh <= 0:
            raise ValueError(
                "MAX_KWH_PAR_RELEVE doit être un nombre positif et fini."
            )

        silver = (
            reader
            .load(SILVER_PATH)
            .select(*COLONNES)
            .persist()
        )

        try:
            return verifier(silver, max_kwh)
        finally:
            silver.unpersist()

    except Exception as exc:
        print(
            f"ERREUR quality_check ({SILVER_PATH}) : {exc}",
            file=sys.stderr
        )
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())