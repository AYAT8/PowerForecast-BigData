"""E3 - Silver -> Gold (Spark SQL) : consommation par foyer, quartier et jour. Copie vers PostgreSQL pour Superset."""
import sys
from pyspark.sql.functions import col, lit
from common import get_spark, date_demandee, SILVER_PATH, GOLD_PATH, JDBC_URL, JDBC_PROPS

COLONNES = ["household_id", "quartier", "date", "conso_kwh", "pic_demi_heure", "nb_releves"]

jour = date_demandee("silver_to_gold")
spark = get_spark("silver_to_gold", cores=2, memory="1g")


def arreter(message):
    # Code de sortie 1 pour que la tâche Airflow passe en échec
    print(f"ERREUR silver_to_gold : {message}", file=sys.stderr)
    spark.stop()
    sys.exit(1)


# Une table Hudi se reconnaît à son dossier .hoodie
hoodie = spark._jvm.org.apache.hadoop.fs.Path(SILVER_PATH.rstrip("/") + "/.hoodie")
if not hoodie.getFileSystem(spark._jsc.hadoopConfiguration()).exists(hoodie):
    arreter(f"table Silver introuvable à {SILVER_PATH} (lancer bronze_to_silver.py d'abord)")

silver = spark.read.format("hudi").load(SILVER_PATH)
if jour is not None:
    silver = silver.filter(col("date") == lit(str(jour)))
    if silver.isEmpty():
        arreter(f"aucun relevé Silver le {jour} à {SILVER_PATH}")
    # Un Gold d'avant le partitionnement par date ne peut pas être complété jour par jour
    racine = spark._jvm.org.apache.hadoop.fs.Path(GOLD_PATH)
    fs = racine.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(racine) and any(f.getPath().getName().endswith(".parquet") for f in fs.listStatus(racine)):
        arreter(f"Gold à l'ancien format à {GOLD_PATH} : relancer une fois silver_to_gold.py sans --date")
elif silver.isEmpty():
    arreter(f"table Silver vide à {SILVER_PATH}")
silver.createOrReplaceTempView("silver")

# Quartier manquant -> « inconnu » : le foyer reste dans Gold sans être mélangé à un vrai quartier
gold = spark.sql("""
    SELECT household_id, COALESCE(quartier, 'inconnu') AS quartier, date,
           ROUND(SUM(kwh), 3) AS conso_kwh,
           ROUND(MAX(kwh), 3) AS pic_demi_heure,
           CAST(COUNT(*) AS INT) AS nb_releves
    FROM silver
    GROUP BY household_id, COALESCE(quartier, 'inconnu'), date""")

# Un dossier par jour : avec --date, seul le dossier de ce jour est remplacé (mode dynamique)
(gold.repartition("date").write.mode("overwrite").partitionBy("date")
 .option("partitionOverwriteMode", "dynamic" if jour else "static").parquet(GOLD_PATH))

# On relit le Parquet au lieu de refaire l'agrégation (un cache() éclaterait la sortie en petits fichiers)
gold = spark.read.parquet(GOLD_PATH)
if jour is None:
    (gold.select(*COLONNES).write.mode("overwrite").option("truncate", "true")
     .jdbc(JDBC_URL, "gold_conso_foyer_jour", properties=JDBC_PROPS))
    print("Gold écrit :", gold.count(), "lignes")
else:
    gold = gold.filter(col("date") == lit(str(jour))).select(*COLONNES)
    # Supprimer puis ajouter le jour : relancer la même date ne crée pas de doublon
    jvm = spark._jvm
    jvm.java.lang.Class.forName(JDBC_PROPS["driver"])
    conn = jvm.java.sql.DriverManager.getConnection(JDBC_URL, JDBC_PROPS["user"], JDBC_PROPS["password"])
    try:
        req = conn.prepareStatement("DELETE FROM gold_conso_foyer_jour WHERE date = ?")
        req.setDate(1, jvm.java.sql.Date.valueOf(str(jour)))
        req.executeUpdate()
    finally:
        conn.close()
    gold.write.mode("append").jdbc(JDBC_URL, "gold_conso_foyer_jour", properties=JDBC_PROPS)
    print(f"Gold écrit pour le {jour} :", gold.count(), "lignes")
