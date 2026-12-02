"""GBTRegressor : prévoit la consommation journalière de chaque foyer, comparée à une référence simple (J-7)."""
import os
import sys
from datetime import timedelta
from pyspark.sql import Window
from pyspark.sql.functions import (avg, col, count, current_timestamp, datediff, dayofweek,
                                   lit, max as smax, month, round as sround)
from pyspark.sql.utils import AnalysisException
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from common import get_spark, date_demandee, GOLD_PATH, JDBC_URL, JDBC_PROPS

TEST_DAYS = int(os.getenv("TEST_DAYS", "7"))
MAX_ITER = 30
MAX_DEPTH = 4
SEED = 42
FEATURES = ["conso_j1", "conso_j7", "moy_7j", "jour_sem", "mois"]

jour = date_demandee("gbt_prevision")
spark = get_spark("gbt_prevision", cores=2, memory="1g")


def arreter(message):
    # Code de sortie 1 pour que la tâche Airflow passe en échec
    print(f"ERREUR gbt_prevision : {message}", file=sys.stderr)
    spark.stop()
    sys.exit(1)


if TEST_DAYS < 1:
    arreter(f"TEST_DAYS doit être au moins 1 (reçu {TEST_DAYS})")
chemin = spark._jvm.org.apache.hadoop.fs.Path(GOLD_PATH)
if not chemin.getFileSystem(spark._jsc.hadoopConfiguration()).exists(chemin):
    arreter(f"Gold introuvable à {GOLD_PATH} (lancer silver_to_gold.py d'abord)")
try:
    gold = spark.read.parquet(GOLD_PATH)
except AnalysisException:
    arreter(f"Gold illisible ou vide à {GOLD_PATH}")
if gold.isEmpty():
    arreter(f"Gold vide à {GOLD_PATH}")
if jour is not None:
    # Le jour traité devient le dernier jour connu : rien de postérieur n'entre dans les features ni l'entraînement
    gold = gold.filter(col("date") <= lit(str(jour)))
    if gold.filter(col("date") == lit(str(jour))).isEmpty():
        arreter(f"aucune donnée Gold le {jour} (lancer silver_to_gold.py --date {jour} d'abord)")

# Une ligne par foyer et par jour, plus une ligne sans conso pour le lendemain du dernier jour connu
jours = gold.groupBy("household_id", "date").agg(smax("conso_kwh").alias("conso_kwh"))
date_lendemain = jours.agg(smax("date")).first()[0] + timedelta(days=1)
lendemain = (jours.select("household_id").distinct()
             .withColumn("date", lit(date_lendemain)).withColumn("conso_kwh", lit(None).cast("double")))

# Fenêtres en jours calendaires (pas en lignes) : un jour manquant donne NULL au lieu d'un faux J-7.
# Elles ne regardent que le passé, le jour à prédire n'entre jamais dans ses propres features.
w = Window.partitionBy("household_id").orderBy("n_jour")
d = (jours.unionByName(lendemain).withColumn("n_jour", datediff("date", lit("1970-01-01")))
     .withColumn("conso_j1", smax("conso_kwh").over(w.rangeBetween(-1, -1)))
     .withColumn("conso_j7", smax("conso_kwh").over(w.rangeBetween(-7, -7)))
     .withColumn("moy_7j", avg("conso_kwh").over(w.rangeBetween(-7, -1)))
     .withColumn("nb_7j", count("conso_kwh").over(w.rangeBetween(-7, -1)))
     .withColumn("jour_sem", dayofweek("date"))
     .withColumn("mois", month("date"))
     .filter(col("conso_j1").isNotNull() & col("conso_j7").isNotNull() & (col("nb_7j") == 7)))
d = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(d).cache()

connus = d.filter(col("conso_kwh").isNotNull())
dates = sorted(r["date"] for r in connus.select("date").distinct().collect())
if not dates:
    arreter("Gold trop court : il faut au moins 8 jours consécutifs par foyer pour calculer J-7")
if TEST_DAYS >= len(dates):
    arreter(f"TEST_DAYS={TEST_DAYS} trop grand : seulement {len(dates)} jours exploitables, "
            "il en faut au moins un pour l'entraînement")

# Découpage par date : les TEST_DAYS derniers jours en test, tout ce qui précède en entraînement
coupure = dates[-TEST_DAYS]
train = connus.filter(col("date") < lit(coupure))
test = connus.filter(col("date") >= lit(coupure))
print(f"Entraînement : {dates[0]} -> {dates[-TEST_DAYS - 1]} ({len(dates) - TEST_DAYS} jours), "
      f"test : {coupure} -> {dates[-1]} ({TEST_DAYS} jours)")

model = GBTRegressor(featuresCol="features", labelCol="conso_kwh",
                     maxIter=MAX_ITER, maxDepth=MAX_DEPTH, seed=SEED).fit(train)
pred = model.transform(test).withColumnRenamed("prediction", "conso_prevue").cache()

res = []
for nom, colonne in [("GBT", "conso_prevue"), ("reference_J-7", "conso_j7")]:
    for m in ("rmse", "mae"):
        v = RegressionEvaluator(labelCol="conso_kwh", predictionCol=colonne, metricName=m).evaluate(pred)
        print(f"{nom} {m} = {v:.4f}")
        res.append((nom, m, float(v)))

# Jours de test + prévision du lendemain (conso_reelle NULL)
futur = model.transform(d.filter(col("conso_kwh").isNull())).withColumnRenamed("prediction", "conso_prevue")
previsions = (pred.unionByName(futur)
              .select("household_id", "date", col("conso_kwh").alias("conso_reelle"),
                      sround("conso_prevue", 3).alias("conso_prevue"), col("conso_j7").alias("conso_reference")))

previsions.write.mode("overwrite").option("truncate", "true").jdbc(JDBC_URL, "previsions_conso", properties=JDBC_PROPS)
(spark.createDataFrame(res, "modele STRING, metrique STRING, valeur DOUBLE")
 .withColumn("date_calcul", current_timestamp()).select("date_calcul", "modele", "metrique", "valeur")
 .write.mode("append").jdbc(JDBC_URL, "metriques_modeles", properties=JDBC_PROPS))
print(f"Prévisions écrites : {pred.count()} lignes de test et {futur.count()} pour le {date_lendemain}")
