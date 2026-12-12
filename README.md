
# Prévision de la consommation électrique

Projet Big Data (module Big Data, filière ADIA) : **Sources → Kafka → Data Lake Bronze → Silver → Gold → Dashboard Superset**, traité par **Spark**, orchestré par **Airflow** et déployé avec **Docker Compose**. La Silver est une table Hudi, le Gold est en Parquet (voir `docs/architecture.md`).

Objectifs :
- Prévoir la consommation électrique avec GBTRegressor.
- Regrouper les clients selon leurs profils de consommation avec KMeans.

## 1. Lancer toute la plateforme

**1. Préparer les données** (non versionnées). Placer dans `data/` :

- le dossier `Small LCL Data/`, contenu dans `Partitioned LCL Data.zip` (environ 760 Mo) du
  [London Datastore](https://data.london.gov.uk/dataset/smartmeter-energy-use-data-in-london-households) ;
- le fichier `informations_households.csv` du jeu
  [Smart meters in London](https://www.kaggle.com/datasets/jeanmidev/smart-meters-in-london) (Kaggle).

Puis générer `data/dataset_sample.csv` (Python avec `pandas`) :

```bash
python scripts/make_sample.py --n 200 --seed 42
```

**2. Démarrer les services**

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Sous Windows, si la construction s'arrête sur « additional privileges requested », définir d'abord cette variable
dans le même terminal, puis relancer la commande :

```powershell
$env:BUILDX_BAKE_ENTITLEMENTS_FS = "0"
```

**3. Attendre la fin du producteur** : « INGESTION TERMINÉE » dans `docker compose logs producer`
(environ 30 minutes pour 872 197 relevés à 500 messages par seconde).

**4. Activer le DAG.** Il est en pause par défaut : dans Airflow (http://localhost:8081), activer l'interrupteur à gauche de `conso_quotidien`.
Une première exécution démarre aussitôt avec la date `2012-12-31` (environ 25 minutes).
Pour le relancer ensuite, voir la partie 3.1.

**5. Importer le dashboard**, une seule fois, quand le DAG est terminé :

```powershell
docker compose cp superset/dashboard_consommation.zip superset:/tmp/dashboard.zip
docker compose cp superset/creer_dashboard.py superset:/tmp/creer_dashboard.py
docker compose exec superset python /tmp/creer_dashboard.py importer /tmp/dashboard.zip
```

Sous Git Bash, préfixer la dernière commande par `MSYS_NO_PATHCONV=1`.

Prévoir au moins **8 Go de RAM** alloués à Docker.

La première construction peut prendre plusieurs minutes en raison du téléchargement des images et des dépendances.

| Service | URL | Identifiants |
|---|---|---|
| MinIO | http://localhost:9001 | `.env` |
| Spark Master | http://localhost:8080 (ou `SPARK_UI_PORT`) | — |
| Airflow | http://localhost:8081 | `.env` |
| Superset | http://localhost:8088 | `.env` |
| PostgreSQL | localhost:5432 (base `conso`) | `.env` |
| Kafka depuis le PC | localhost:29092 | — |

Si un port est déjà utilisé, modifier la variable correspondante dans `.env`.

## 2. E1 — Sources et ingestion Kafka

### 2.1 Sources de données

Les données de consommation proviennent du dataset London
Smart Meter.

Deux sources sont utilisées :

- `data/Small LCL Data/` : fichiers CSV contenant les relevés de consommation.
- `data/informations_households.csv` : métadonnées des foyers.

Les fichiers de relevés sont nommés selon le format :

`LCL-June2015v2_*.csv`

Les colonnes originales des fichiers de consommation sont :

| Colonne | Description |
|---|---|
| `LCLid` | Identifiant du foyer |
| `DateTime` | Date et heure du relevé |
| `KWH/hh (per half hour)` | Consommation électrique par demi-heure |

Le fichier de métadonnées contient notamment :

- `LCLid`
- `Acorn_grouped`

La colonne `Acorn_grouped` est utilisée comme valeur de `quartier`.

### 2.2 Préparation et échantillonnage

Le script `scripts/make_sample.py` prépare les données avant leur ingestion dans Kafka.

Il permet de :

- Sélectionner aléatoirement un nombre de foyers.
- Conserver tous les relevés des foyers sélectionnés.
- Utiliser une graine aléatoire pour reproduire la sélection.
- Associer les métadonnées aux relevés.
- Éliminer les doublons sur `(household_id, ts)`.
- Trier globalement les relevés par date et heure.

Pour sélectionner 200 foyers avec la seed 42 :

```powershell
python scripts/make_sample.py --n 200 --seed 42
```

Le fichier généré est :

`data/dataset_sample.csv`

Pour traiter tous les foyers :

```powershell
python scripts/make_sample.py --full
```

Le mode complet est destiné aux traitements adaptés à la capacité disponible. Pour les tests et les démonstrations, l'échantillon de 200 foyers est privilégié.

### 2.3 Format du dataset préparé

Le fichier `dataset_sample.csv` contient quatre colonnes :

| Colonne | Description |
|---|---|
| `household_id` | Identifiant du foyer |
| `ts` | Date et heure du relevé |
| `kwh` | Consommation électrique |
| `quartier` | Catégorie issue de `Acorn_grouped` |

Exemple de structure :

```csv
household_id,ts,kwh,quartier
MAC000002,2012-10-01 00:00:00,0.123,Affluent
MAC000003,2012-10-01 00:00:00,0.456,Adversity
```

Les valeurs ci-dessus illustrent uniquement le format des colonnes.

### 2.4 Producteur Kafka

Le producteur se trouve dans :

`producer/producteur.py`

Il lit progressivement le fichier `dataset_sample.csv` par blocs de 10 000 lignes par défaut.

Chaque message contient :

- `household_id`
- `ts`
- `kwh`
- `quartier`

La clé Kafka utilisée est `household_id`, afin que les relevés d'un même foyer soient dirigés vers la même partition.

Configuration du producteur :

| Paramètre | Valeur |
|---|---|
| Broker Docker | `kafka:9092` |
| Topic | `releves_compteurs` |
| Nombre de partitions | 3 |
| Clé Kafka | `household_id` |
| `acks` | `all` |
| `retries` | 5 |
| Taille des blocs | 10 000 lignes |

Le producteur gère également :

- La validation des colonnes.
- La conversion des types de données.
- Le comptage des lignes invalides.
- La vérification du tri chronologique entre les blocs.
- La confirmation des envois Kafka.
- Le calcul du débit moyen et de la durée d'ingestion.

### 2.5 Lancement de l'ingestion Kafka

Depuis la racine du projet :

Démarrer Kafka :

```powershell
docker compose up -d kafka
```

Construire l'image du producteur :

```powershell
docker compose build producer
```

Vérifier que le fichier CSV est accessible dans le conteneur :

```powershell
docker compose run --rm --no-deps producer ls -lh /data/dataset_sample.csv
```

Lancer l'ingestion :

```powershell
docker compose run --rm producer
```

Le producteur affiche un bilan contenant :

- Le nombre de messages envoyés.
- Le nombre de lignes invalides ignorées.
- La durée totale.
- Le débit moyen en messages par seconde.

### 2.6 Vérification du topic Kafka

Lister les topics :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Afficher les informations du topic :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic releves_compteurs
```

Vérifier les offsets :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic releves_compteurs
```

Les offsets représentent les positions des messages dans les partitions. Pour connaître précisément le nombre de messages d'une exécution particulière, comparer les offsets avant et après cette exécution.

## 3. Parcours d'une donnée

1. `scripts/make_sample.py` prépare le fichier `data/dataset_sample.csv`.
2. `producer` lit les relevés et les envoie au topic Kafka `releves_compteurs`.
3. `bronze-stream` (Spark Streaming) copie les messages bruts dans `s3a://bronze/releves/`.
4. Airflow (`conso_quotidien`) lance les traitements :
   - `bronze_to_silver`
   - `quality_check`
   - `silver_to_gold`
   - `kmeans_profils`
   - `gbt_prevision`
5. Les résultats Gold, les profils et les prévisions sont copiés dans PostgreSQL (`conso`) et affichés dans Superset.

Lancer le DAG manuellement :

Airflow → `conso_quotidien` → Trigger DAG.

Pour une démonstration complète, attendre la fin du producteur :

```powershell
docker compose logs producer
```

Puis déclencher le DAG Airflow.

### 3.1 Lancer le DAG

1. Ouvrir http://localhost:8081 et se connecter avec `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` du `.env`.
2. Ouvrir `conso_quotidien`, puis **Trigger DAG** (bouton ▶). Le formulaire propose le paramètre `date_donnees`.
3. Garder `2012-12-31` (dernier jour des données) ou saisir un autre jour de 2012, puis **Trigger**.

`date_donnees` est passé avec `--date` à `kmeans_profils` et `gbt_prevision` : KMeans n'utilise que les relevés
jusqu'à ce jour, et GBT prévoit le lendemain. `bronze_to_silver` traite les nouveaux relevés de Bronze, `quality_check`
contrôle toute la Silver, et `silver_to_gold` reconstruit tout le Gold : GBT dispose ainsi de l'historique dès le
premier lancement. Les données datant de 2012, la date du jour d'Airflow
(`{{ ds }}`) ne trouverait rien ; avec des données continues, on pourrait l'utiliser à la place.

En ligne de commande :

```bash
MSYS_NO_PATHCONV=1 docker compose exec airflow airflow dags trigger conso_quotidien --conf '{"date_donnees": "2012-12-31"}'
```

## 4. Équipe

| Rôle | Responsabilité | Dossiers |
|---|---|---|
| E1 | Sources et ingestion Kafka | `producer/`, `data/`, `scripts/` |
| E2 | Data Lake et Lakehouse Hudi | `spark/jobs/kafka_to_bronze.py`, `bronze_to_silver.py`, `quality_check.py` |
| E3 | Traitements Spark et Machine Learning | `spark/`, `silver_to_gold.py`, `kmeans_profils.py`, `gbt_prevision.py` |
| E4 | Airflow, dashboard et intégration Docker | `airflow/`, `superset/`, `sql/`, `docker-compose.yml` |

## 5. Interfaces entre couches

Consulter le document :

`docs/contrat_de_donnees.md`

Topic Kafka :

`releves_compteurs`

Buckets :

- `bronze`
- `silver`
- `gold`
- `checkpoints`

Emplacement Silver :

`s3a://silver/releves`

Emplacement Gold :

`s3a://gold/conso_foyer_jour`

Les interfaces entre les couches doivent respecter le contrat de données défini par l'équipe.

## 6. Structure du dépôt

```text
PowerForecast-BigData/
│
├── data/
│   ├── Small LCL Data/
│   ├── informations_households.csv
│   └── dataset_sample.csv
│
├── scripts/
│   └── make_sample.py
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producteur.py
│
├── spark/
│   ├── Dockerfile
│   └── jobs/
│
├── airflow/
├── superset/
├── sql/
├── docs/
│   └── contrat_de_donnees.md
│
├── docker-compose.yml
├── .env.example
└── README.md
```

## 7. Commandes utiles

Démarrer certains services :

```powershell
docker compose up -d kafka minio
```

Afficher les services :

```powershell
docker compose ps
```

Suivre les logs de Kafka :

```powershell
docker compose logs -f kafka
```

Suivre les logs du Producer :

```powershell
docker compose logs producer
```

Arrêter les conteneurs :

```powershell
docker compose down
```

Arrêter les conteneurs et supprimer les volumes :

```powershell
docker compose down -v
```

Attention : `docker compose down -v` supprime les volumes associés et peut entraîner la perte des données persistées.

## 8. Problèmes fréquents

- **Code 137** : mémoire insuffisante. Augmenter la RAM allouée à Docker.
- **Connection refused Kafka** : utiliser `kafka:9092` depuis les conteneurs et `localhost:29092` depuis le PC.
- **ClassNotFoundException** : vérifier les versions des JAR dans `spark/download_jars.sh`.
- **Problème de port** : vérifier les ports déjà utilisés sur le PC et les variables correspondantes dans `.env`.
- **Fichier CSV introuvable dans le Producer** : vérifier que `data/dataset_sample.csv` existe et que le volume `./data:/data:ro` est correctement configuré.
- **Colonnes manquantes** : vérifier les noms des colonnes dans le CSV préparé et le contrat de données.
