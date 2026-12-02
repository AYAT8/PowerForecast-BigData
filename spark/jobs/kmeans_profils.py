"""E3 - KMeans : regroupe les foyers par profil horaire de consommation (24 valeurs par foyer)."""
import os
import sys
from pyspark.sql.functions import hour, avg, col, current_timestamp, lit, max as smax
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from common import get_spark, date_demandee, SILVER_PATH, JDBC_URL, JDBC_PROPS

K = int(os.getenv("KMEANS_K", "4"))
jour = date_demandee("kmeans_profils")
spark = get_spark("kmeans_profils", cores=2, memory="1g")


def arreter(message):
    # Code de sortie 1 pour que la tâche Airflow passe en échec
    print(f"ERREUR kmeans_profils : {message}", file=sys.stderr)
    spark.stop()
    sys.exit(1)


if K < 2:
    arreter(f"KMEANS_K doit être au moins 2 (reçu {K})")
hoodie = spark._jvm.org.apache.hadoop.fs.Path(SILVER_PATH.rstrip("/") + "/.hoodie")
if not hoodie.getFileSystem(spark._jsc.hadoopConfiguration()).exists(hoodie):
    arreter(f"table Silver introuvable à {SILVER_PATH} (lancer bronze_to_silver.py d'abord)")
silver = spark.read.format("hudi").load(SILVER_PATH)
if jour is not None:
    # Jamais de relevé postérieur à la date traitée
    silver = silver.filter(col("date") <= lit(str(jour)))
if silver.isEmpty():
    arreter(f"table Silver vide à {SILVER_PATH}" + (f" jusqu'au {jour}" if jour else ""))
nb_jours = silver.select("date").distinct().count()
print(f"Silver lue : {nb_jours} jours, jusqu'au {silver.agg(smax('date')).first()[0]}")

heures = [str(h) for h in range(24)]
horaire = (silver.withColumn("h", hour("ts")).groupBy("household_id")
           .pivot("h", list(range(24))).agg(avg("kwh")).na.fill(0)).cache()
nb_foyers = horaire.count()
if nb_foyers < K:
    arreter(f"{nb_foyers} foyers seulement, impossible de former {K} profils (KMEANS_K)")

# Part de la conso journalière à chaque heure : KMeans compare la FORME de la courbe,
# pas le niveau (sinon un même type se scinde en « gros » et « petits » consommateurs).
total = sum(col(h) for h in heures)
forme = horaire.select("household_id", *[(col(h) / total).alias(h) for h in heures]).na.fill(0)
vec = VectorAssembler(inputCols=heures, outputCol="raw").transform(forme)
data = StandardScaler(inputCol="raw", outputCol="features", withMean=True).fit(vec).transform(vec).cache()

for k in range(2, min(8, nb_foyers)):
    sc = ClusteringEvaluator(featuresCol="features").evaluate(
        KMeans(k=k, seed=42, featuresCol="features").fit(data).transform(data))
    print(f"k={k} silhouette={sc:.3f}")

pred = KMeans(k=K, seed=42, featuresCol="features", predictionCol="brut").fit(data).transform(data)
silhouette = ClusteringEvaluator(featuresCol="features", predictionCol="brut").evaluate(pred)

# Courbe moyenne en kWh de chaque profil (k lignes, on les rapatrie)
courbes = {r["brut"]: [r[h] for h in heures] for r in
           pred.select("household_id", "brut").join(horaire, "household_id")
           .groupBy("brut").agg(*[avg(f"`{h}`").alias(h) for h in heures]).collect()}

# Numéros KMeans arbitraires -> profils triés par heure de pic, plus stables d'une exécution à l'autre
def heure_pic(brut):
    return max(range(24), key=lambda h: courbes[brut][h])

ordre = sorted(courbes, key=lambda b: (heure_pic(b), b))
numero = {brut: i for i, brut in enumerate(ordre)}
correspondance = spark.createDataFrame([(b, n) for b, n in numero.items()], "brut INT, profil INT")

(pred.join(correspondance, "brut").select("household_id", "profil")
 .write.mode("overwrite").option("truncate", "true").jdbc(JDBC_URL, "profils_foyers", properties=JDBC_PROPS))
(spark.createDataFrame([(numero[b], h, float(courbes[b][h])) for b in ordre for h in range(24)],
                       "profil INT, heure INT, kwh_moyen DOUBLE")
 .write.mode("overwrite").option("truncate", "true").jdbc(JDBC_URL, "profils_courbes", properties=JDBC_PROPS))
(spark.createDataFrame([("KMeans", "silhouette", float(silhouette))], "modele STRING, metrique STRING, valeur DOUBLE")
 .withColumn("date_calcul", current_timestamp()).select("date_calcul", "modele", "metrique", "valeur")
 .write.mode("append").jdbc(JDBC_URL, "metriques_modeles", properties=JDBC_PROPS))

print(f"Profils écrits : {nb_foyers} foyers, k={K}, silhouette={silhouette:.3f}")
for b in ordre:
    print(f"  profil {numero[b]} : pic à {heure_pic(b)} h")
