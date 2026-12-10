# spark/

Image Spark du projet (utilisée par `spark-master`, `spark-worker` et `bronze-stream`) et jobs de traitement.

- `Dockerfile` : Spark 3.5.3, Python 3.10, avec les JAR Hudi, S3A, Kafka et PostgreSQL
- `download_jars.sh` : téléchargement des JAR (réutilisé par l'image Airflow)
- `jobs/common.py` : session Spark, chemins du Data Lake et options Hudi partagés par tous les jobs

## Lancer un job

PowerShell :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_to_gold.py
```

Git Bash (sinon le chemin `/opt/...` est converti en chemin Windows) :

```bash
MSYS_NO_PATHCONV=1 docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_to_gold.py
```

Pour tester sans toucher aux vraies données, ajouter par exemple `-e SILVER_PATH=s3a://silver/releves_test` après `exec`.

## Option `--date` (lancement quotidien)

Les trois jobs acceptent `--date AAAA-MM-JJ`, placé après le nom du script. Sans l'option, ils traitent tout
l'historique, comme avant. Ils affichent toujours en première ligne la date utilisée. Une date invalide arrête
le job avec le code 1, avant toute écriture.

| Job | Avec `--date J` |
|---|---|
| `silver_to_gold.py` | recalcule seulement le jour J et remplace ce jour dans le Gold (Parquet et PostgreSQL), sans doublon ; erreur si la Silver n'a rien ce jour-là |
| `kmeans_profils.py` | n'utilise que les relevés jusqu'à J inclus |
| `gbt_prevision.py` | J devient le dernier jour connu : test sur les `TEST_DAYS` jours qui finissent à J, prévision pour J+1 ; erreur si le Gold n'a pas J |

```bash
MSYS_NO_PATHCONV=1 docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_to_gold.py --date 2012-11-15
```

Le Gold Parquet est partitionné par date (`date=AAAA-MM-JJ/`). Un Gold à l'ancien format (sans dossiers par date)
est refusé par `--date` : il suffit de relancer une fois `silver_to_gold.py` sans option.

## Job `silver_to_gold.py`

Lit la table Hudi Silver (`SILVER_PATH`) et calcule, par foyer, quartier et jour, la consommation totale,
le pic sur une demi-heure et le nombre de relevés. Écrit le résultat en Parquet partitionné par date (`GOLD_PATH`) et remplace
le contenu de la table PostgreSQL `gold_conso_foyer_jour`. Un quartier manquant devient `inconnu`.
Si Silver est introuvable ou vide, le job s'arrête en erreur.

```powershell
docker compose exec -e SILVER_PATH=s3a://silver/releves_factice -e GOLD_PATH=s3a://gold/conso_foyer_jour_factice spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_to_gold.py
```

```bash
MSYS_NO_PATHCONV=1 docker compose exec -e SILVER_PATH=s3a://silver/releves_factice -e GOLD_PATH=s3a://gold/conso_foyer_jour_factice spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/silver_to_gold.py
```

Sur le jeu de test (60 foyers, 60 jours) : `Gold écrit : 3600 lignes`, 48 relevés par foyer et par jour.

## Job `kmeans_profils.py`

Lit la table Silver et décrit chaque foyer par sa courbe moyenne sur 24 heures, ramenée à des parts de sa
consommation journalière (on compare la forme, pas le volume). Les foyers à moins de 0,1 kWh/jour (compteur
quasi inactif) sont exclus et n'ont pas de profil ; le job affiche leur nombre. KMeans regroupe ensuite les foyers
en `KMEANS_K` profils (4 par défaut). Pour chaque k, `NB_GRAINES` initialisations (graines 42, 43, ...) sont
essayées et la meilleure silhouette est gardée ; le score est affiché pour k de 2 à 7. Les foyers sont triés par
identifiant avant l'entraînement : deux exécutions sur les mêmes données donnent le même résultat. Les profils sont
numérotés par heure de pic croissante. Écrit `profils_foyers` (profil de chaque foyer) et `profils_courbes` (courbe en kWh de chaque
profil), et ajoute le score silhouette dans `metriques_modeles`. S'arrête en erreur si Silver est introuvable
ou vide, ou s'il y a moins de foyers que de profils.

```powershell
docker compose exec -e SILVER_PATH=s3a://silver/releves_factice -e KMEANS_K=4 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/kmeans_profils.py
```

```bash
MSYS_NO_PATHCONV=1 docker compose exec -e SILVER_PATH=s3a://silver/releves_factice -e KMEANS_K=4 spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/kmeans_profils.py
```

Sur le jeu factice (4 types de foyers) : meilleur score à k=4 (environ 0,98), d'où `KMEANS_K=4` ci-dessus.
Sur les données réelles (199 foyers retenus sur 200) : meilleure silhouette entre k=3 et k=5 à k=4 (0,339,
contre 0,331 pour k=3), d'où la valeur par défaut. k=2 (0,84) est écarté : deux groupes sont trop grossiers pour décrire des profils.

## Job `gbt_prevision.py`

Lit le Gold (`GOLD_PATH`) et prévoit la consommation journalière de chaque foyer avec un GBTRegressor, à partir
de J-1, J-7, la moyenne des 7 jours précédents, le jour de la semaine et le mois. Les `TEST_DAYS` derniers jours
servent de test (7 par défaut), les précédents à l'entraînement. Le modèle est comparé à la référence J-7 (même
jour la semaine précédente). Remplace `previsions_conso` (jours de test, plus le lendemain du dernier jour connu
avec `conso_reelle` vide) et ajoute RMSE et MAE des deux (`GBT`, `reference_J-7`) dans `metriques_modeles`.
S'arrête en erreur si le Gold est introuvable ou vide, si aucun foyer n'a 8 jours consécutifs, ou si `TEST_DAYS`
ne laisse aucun jour pour l'entraînement.

```powershell
docker compose exec -e GOLD_PATH=s3a://gold/conso_foyer_jour_factice spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/gbt_prevision.py
```

```bash
MSYS_NO_PATHCONV=1 docker compose exec -e GOLD_PATH=s3a://gold/conso_foyer_jour_factice spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /jobs/gbt_prevision.py
```

Sur le jeu de test : 480 lignes (60 foyers × 7 jours + 60 pour le lendemain), GBT et J-7 proches (MAE ≈ 0,23 kWh).

## Variables d'environnement

| Variable | Rôle | Défaut |
|---|---|---|
| `SILVER_PATH` | table Hudi Silver | `s3a://silver/releves` |
| `GOLD_PATH` | Parquet Gold | `s3a://gold/conso_foyer_jour` |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | accès MinIO (S3A) | `minioadmin` / `minioadmin123` |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | accès PostgreSQL (JDBC) | `postgres` / `postgres` |
| `KAFKA_TOPIC` | topic des relevés | `releves_compteurs` |
| `KMEANS_K` | nombre de profils de `kmeans_profils.py` | `4` |
| `NB_GRAINES` | initialisations essayées par k dans `kmeans_profils.py` | `10` |
| `TEST_DAYS` | nombre de derniers jours en test dans `gbt_prevision.py` | `7` |

Les identifiants viennent du `.env`. `SILVER_PATH` et `GOLD_PATH` ne servent que pour les tests.

## Erreurs fréquentes

- `ClassNotFoundException` : un JAR manque ou n'a pas la bonne version, voir `download_jars.sh`.
- `Initial job has not accepted any resources` : worker absent ou déjà occupé, vérifier `docker compose logs spark-master`.
- Erreur S3A (403, `NoSuchBucket`) : vérifier le `.env` et que `minio-init` a fini en `Exited (0)`.
- Erreur JDBC : PostgreSQL pas encore *healthy* ou table absente (`sql/init.sql`).
- `Python in worker has different version` : le driver et les workers doivent avoir la même version de Python (3.10).
