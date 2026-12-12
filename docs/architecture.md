# Architecture
Sources (CSV rejoué) → **Kafka** (`releves_compteurs`) → **Bronze** (MinIO, Parquet brut) → **Silver** (Hudi, nettoyé, upsert) → **Gold** (agrégats) → **Superset**.
Spark traite entre les zones ; **Airflow** orchestre le batch quotidien ; **Docker Compose** lance l'ensemble.

| Étape | Service Docker | Responsable |
|---|---|---|
| Sources / Kafka | kafka, kafka-init, producer | E1 |
| Data Lake / Hudi | minio, minio-init, bronze-stream, jobs bronze/silver/quality | E2 |
| Spark / ML | spark-master, spark-worker, jobs gold/kmeans/gbt | E3 |
| Orchestration / Dashboard | postgres, airflow, superset | E4 |

**Pourquoi Superset lit PostgreSQL et pas les fichiers Hudi.** Superset interroge des bases SQL. Lire Hudi
directement demanderait un moteur de requêtes de plus (Trino ou Spark Thrift Server) à faire tourner sur nos machines.
Les jobs Spark copient donc leurs résultats, déjà agrégés et peu volumineux, dans PostgreSQL, qui répond vite.

**Pourquoi le Gold est en Parquet et pas en Hudi.** Le Gold se recalcule entièrement à partir de la Silver, par jours
entiers : on remplace les partitions (toutes dans le DAG, une seule avec `--date`), sans mise à jour ligne par ligne.
L'upsert de Hudi sert surtout à la Silver, où un même relevé peut arriver plusieurs fois.

TODO (tous) : ajouter ici le schéma dessiné de l'architecture (image) pour le cahier des charges.
