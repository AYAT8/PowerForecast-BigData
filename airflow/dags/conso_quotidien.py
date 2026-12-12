"""E4 - DAG quotidien : Bronze -> Silver -> contrôle qualité -> Gold -> KMeans -> prévision.
Le flux Kafka -> Bronze tourne en continu dans le service `bronze-stream` (hors DAG)."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

# Le driver tourne dans ce conteneur : les executors doivent pouvoir le joindre par son nom de service
SUBMIT = ("spark-submit --master spark://spark-master:7077"
          " --conf spark.driver.host=airflow --conf spark.driver.bindAddress=0.0.0.0 /jobs/")
# Données de 2012 : avec des données continues, on remplacerait par {{ ds }}
DATE = " --date {{ params.date_donnees }}"

with DAG(
    dag_id="conso_quotidien",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,    # une exécution à la fois : le worker Spark n'a que 4 cœurs
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={"date_donnees": Param("2012-12-31", type="string", format="date",
                                  description="Dernier jour connu pour KMeans et GBT")},
    tags=["conso-electrique"],
) as dag:
    silver = BashOperator(task_id="bronze_vers_silver", bash_command=SUBMIT + "bronze_to_silver.py")
    controle = BashOperator(task_id="controle_qualite", bash_command=SUBMIT + "quality_check.py")
    # Gold reconstruit en entier (sans --date) : au premier lancement, GBT a besoin de tout l'historique
    gold = BashOperator(task_id="agregats_gold", bash_command=SUBMIT + "silver_to_gold.py")
    kmeans = BashOperator(task_id="profils_kmeans", bash_command=SUBMIT + "kmeans_profils.py" + DATE)
    prevision = BashOperator(task_id="prevision_gbt", bash_command=SUBMIT + "gbt_prevision.py" + DATE)

    # KMeans puis GBT, l'un après l'autre : le worker n'a que 4 cœurs
    silver >> controle >> gold >> kmeans >> prevision
