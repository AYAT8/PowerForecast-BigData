
# PrÃ©vision de la consommation Ã©lectrique

Projet Big Data (module Big Data, filiÃ¨re ADIA) : **Sources â†’ Kafka â†’ Data Lake Bronze â†’ Lakehouse Hudi Silver/Gold â†’ Spark â†’ Dashboard Superset**, orchestrÃ© par **Airflow** et dÃ©ployÃ© avec **Docker Compose**.

Objectifs :
- PrÃ©voir la consommation Ã©lectrique avec GBTRegressor.
- Regrouper les clients selon leurs profils de consommation avec KMeans.

## 1. Lancer toute la plateforme

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```

PrÃ©voir au moins **8 Go de RAM** allouÃ©s Ã  Docker.

La premiÃ¨re construction peut prendre plusieurs minutes en raison du tÃ©lÃ©chargement des images et des dÃ©pendances.

| Service | URL | Identifiants |
|---|---|---|
| MinIO | http://localhost:9001 | `.env` |
| Spark Master | http://localhost:8080 (ou `SPARK_UI_PORT`) | â€” |
| Airflow | http://localhost:8081 | `.env` |
| Superset | http://localhost:8088 | `.env` |
| PostgreSQL | localhost:5432 (base `conso`) | `.env` |
| Kafka depuis le PC | localhost:29092 | â€” |

Si un port est dÃ©jÃ  utilisÃ©, modifier la variable correspondante dans `.env`.

## 2. E1 â€” Sources et ingestion Kafka

### 2.1 Sources de donnÃ©es

Les donnÃ©es de consommation proviennent du dataset London
Smart Meter.

Deux sources sont utilisÃ©es :

- `data/Small LCL Data/` : fichiers CSV contenant les relevÃ©s de consommation.
- `data/informations_households.csv` : mÃ©tadonnÃ©es des foyers.

Les fichiers de relevÃ©s sont nommÃ©s selon le format :

`LCL-June2015v2_*.csv`

Les colonnes originales des fichiers de consommation sont :

| Colonne | Description |
|---|---|
| `LCLid` | Identifiant du foyer |
| `DateTime` | Date et heure du relevÃ© |
| `KWH/hh (per half hour)` | Consommation Ã©lectrique par demi-heure |

Le fichier de mÃ©tadonnÃ©es contient notamment :

- `LCLid`
- `Acorn_grouped`

La colonne `Acorn_grouped` est utilisÃ©e comme valeur de `quartier`.

### 2.2 PrÃ©paration et Ã©chantillonnage

Le script `scripts/make_sample.py` prÃ©pare les donnÃ©es avant leur ingestion dans Kafka.

Il permet de :

- SÃ©lectionner alÃ©atoirement un nombre de foyers.
- Conserver tous les relevÃ©s des foyers sÃ©lectionnÃ©s.
- Utiliser une graine alÃ©atoire pour reproduire la sÃ©lection.
- Associer les mÃ©tadonnÃ©es aux relevÃ©s.
- Ã‰liminer les doublons sur `(household_id, ts)`.
- Trier globalement les relevÃ©s par date et heure.

Pour sÃ©lectionner 200 foyers avec la seed 42 :

```powershell
python scripts/make_sample.py --n 200 --seed 42
```

Le fichier gÃ©nÃ©rÃ© est :

`data/dataset_sample.csv`

Pour traiter tous les foyers :

```powershell
python scripts/make_sample.py --full
```

Le mode complet est destinÃ© aux traitements adaptÃ©s Ã  la capacitÃ© disponible. Pour les tests et les dÃ©monstrations, l'Ã©chantillon de 200 foyers est privilÃ©giÃ©.

### 2.3 Format du dataset prÃ©parÃ©

Le fichier `dataset_sample.csv` contient quatre colonnes :

| Colonne | Description |
|---|---|
| `household_id` | Identifiant du foyer |
| `ts` | Date et heure du relevÃ© |
| `kwh` | Consommation Ã©lectrique |
| `quartier` | CatÃ©gorie issue de `Acorn_grouped` |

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

Il lit progressivement le fichier `dataset_sample.csv` par blocs de 10 000 lignes par dÃ©faut.

Chaque message contient :

- `household_id`
- `ts`
- `kwh`
- `quartier`

La clÃ© Kafka utilisÃ©e est `household_id`, afin que les relevÃ©s d'un mÃªme foyer soient dirigÃ©s vers la mÃªme partition.

Configuration du producteur :

| ParamÃ¨tre | Valeur |
|---|---|
| Broker Docker | `kafka:9092` |
| Topic | `releves_compteurs` |
| Nombre de partitions | 3 |
| ClÃ© Kafka | `household_id` |
| `acks` | `all` |
| `retries` | 5 |
| Taille des blocs | 10 000 lignes |

Le producteur gÃ¨re Ã©galement :

- La validation des colonnes.
- La conversion des types de donnÃ©es.
- Le comptage des lignes invalides.
- La vÃ©rification du tri chronologique entre les blocs.
- La confirmation des envois Kafka.
- Le calcul du dÃ©bit moyen et de la durÃ©e d'ingestion.

### 2.5 Lancement de l'ingestion Kafka

Depuis la racine du projet :

DÃ©marrer Kafka :

```powershell
docker compose up -d kafka
```

Construire l'image du producteur :

```powershell
docker compose build producer
```

VÃ©rifier que le fichier CSV est accessible dans le conteneur :

```powershell
docker compose run --rm --no-deps producer ls -lh /data/dataset_sample.csv
```

Lancer l'ingestion :

```powershell
docker compose run --rm producer
```

Le producteur affiche un bilan contenant :

- Le nombre de messages envoyÃ©s.
- Le nombre de lignes invalides ignorÃ©es.
- La durÃ©e totale.
- Le dÃ©bit moyen en messages par seconde.

### 2.6 VÃ©rification du topic Kafka

Lister les topics :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Afficher les informations du topic :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic releves_compteurs
```

VÃ©rifier les offsets :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic releves_compteurs
```

Les offsets reprÃ©sentent les positions des messages dans les partitions. Pour connaÃ®tre prÃ©cisÃ©ment le nombre de messages d'une exÃ©cution particuliÃ¨re, comparer les offsets avant et aprÃ¨s cette exÃ©cution.

## 3. Parcours d'une donnÃ©e

1. `scripts/make_sample.py` prÃ©pare le fichier `data/dataset_sample.csv`.
2. `producer` lit les relevÃ©s et les envoie au topic Kafka `releves_compteurs`.
3. `bronze-stream` (Spark Streaming) copie les messages bruts dans `s3a://bronze/releves/`.
4. Airflow (`conso_quotidien`) lance les traitements :
   - `bronze_to_silver`
   - `quality_check`
   - `silver_to_gold`
   - `kmeans_profils`
   - `gbt_prevision`
5. Les rÃ©sultats Gold, les profils et les prÃ©visions sont copiÃ©s dans PostgreSQL (`conso`) et affichÃ©s dans Superset.

Lancer le DAG manuellement :

Airflow â†’ `conso_quotidien` â†’ Trigger DAG.

Pour une dÃ©monstration complÃ¨te, attendre la fin du producteur :

```powershell
docker compose logs producer
```

Puis dÃ©clencher le DAG Airflow.

## 4. Ã‰quipe

| RÃ´le | ResponsabilitÃ© | Dossiers |
|---|---|---|
| E1 | Sources et ingestion Kafka | `producer/`, `data/`, `scripts/` |
| E2 | Data Lake et Lakehouse Hudi | `spark/jobs/kafka_to_bronze.py`, `bronze_to_silver.py`, `quality_check.py` |
| E3 | Traitements Spark et Machine Learning | `spark/`, `silver_to_gold.py`, `kmeans_profils.py`, `gbt_prevision.py` |
| E4 | Airflow, dashboard et intÃ©gration Docker | `airflow/`, `superset/`, `sql/`, `docker-compose.yml` |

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

Les interfaces entre les couches doivent respecter le contrat de donnÃ©es dÃ©fini par l'Ã©quipe.

## 6. Structure du dÃ©pÃ´t

```text
PowerForecast-BigData/
â”‚
â”œâ”€â”€ data/
â”‚   â”œâ”€â”€ Small LCL Data/
â”‚   â”œâ”€â”€ informations_households.csv
â”‚   â””â”€â”€ dataset_sample.csv
â”‚
â”œâ”€â”€ scripts/
â”‚   â””â”€â”€ make_sample.py
â”‚
â”œâ”€â”€ producer/
â”‚   â”œâ”€â”€ Dockerfile
â”‚   â”œâ”€â”€ requirements.txt
â”‚   â””â”€â”€ producteur.py
â”‚
â”œâ”€â”€ spark/
â”‚   â”œâ”€â”€ Dockerfile
â”‚   â””â”€â”€ jobs/
â”‚
â”œâ”€â”€ airflow/
â”œâ”€â”€ superset/
â”œâ”€â”€ sql/
â”œâ”€â”€ docs/
â”‚   â””â”€â”€ contrat_de_donnees.md
â”‚
â”œâ”€â”€ docker-compose.yml
â”œâ”€â”€ .env.example
â””â”€â”€ README.md
```

## 7. Commandes utiles

DÃ©marrer certains services :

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

ArrÃªter les conteneurs :

```powershell
docker compose down
```

ArrÃªter les conteneurs et supprimer les volumes :

```powershell
docker compose down -v
```

Attention : `docker compose down -v` supprime les volumes associÃ©s et peut entraÃ®ner la perte des donnÃ©es persistÃ©es.

## 8. ProblÃ¨mes frÃ©quents

- **Code 137** : mÃ©moire insuffisante. Augmenter la RAM allouÃ©e Ã  Docker.
- **Connection refused Kafka** : utiliser `kafka:9092` depuis les conteneurs et `localhost:29092` depuis le PC.
- **ClassNotFoundException** : vÃ©rifier les versions des JAR dans `spark/download_jars.sh`.
- **ProblÃ¨me de port** : vÃ©rifier les ports dÃ©jÃ  utilisÃ©s sur le PC et les variables correspondantes dans `.env`.
- **Fichier CSV introuvable dans le Producer** : vÃ©rifier que `data/dataset_sample.csv` existe et que le volume `./data:/data:ro` est correctement configurÃ©.
- **Colonnes manquantes** : vÃ©rifier les noms des colonnes dans le CSV prÃ©parÃ© et le contrat de donnÃ©es.
