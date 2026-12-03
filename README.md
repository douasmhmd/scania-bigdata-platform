# SCANIA Component X – Plateforme Big Data distribuée de maintenance prédictive

<p align="center">
  <img src="docs/images/scania-truck.png" alt="Camion Scania" width="380">
</p>

Pipeline Big Data de bout en bout sur des données industrielles réelles : une flotte de camions Scania émet sa télémétrie, la plateforme l'ingère avec **Kafka**, l'archive dans **HDFS**, la prépare et entraîne un modèle avec **Spark** (SQL, MLlib), puis prédit **en temps réel** avec **Spark Structured Streaming** les camions dont un composant moteur risque une réparation dans les 48 prochains pas de temps. Les résultats sont restitués dans **PostgreSQL** et visualisés dans **Grafana**.

Tout le cluster tourne en local avec **Docker Compose**.

## Démonstration : flux en temps réel

Producteur → Kafka → inférence Spark → PostgreSQL → Grafana (actualisation 5 s).

https://github.com/user-attachments/assets/2c2237d1-beb8-4a32-815e-69260cbcfaaa

## En bref

| | |
|---|---|
| **Problème** | Anticiper la réparation d'un composant moteur à partir de la télémétrie de chaque camion |
| **Tâche ML** | Classification binaire : réparation dans les 48 prochains pas de temps (oui / non) |
| **Données** | SCANIA Component X : 1,12 million de relevés réels, 23 550 camions, 105 variables |
| **Modèle** | GBT réglé, seuil 0,75 : PR-AUC 0,126 sur le test, environ 4 fois mieux que le hasard |
| **Temps réel** | Délai moyen de bout en bout de 3,4 à 3,7 s, sans perte ni doublon, reprise après panne vérifiée |

## Architecture

![Architecture de déploiement](docs/architecture/architecture-deploiement.png)

La plateforme suit une architecture à deux voies alimentées par le même bus Kafka.

| Couche | Rôle | Implémentation |
|---|---|---|
| **Ingestion** | Transformer l'historique en flux d'événements | Producteur Python (tri par horloge de flotte avec DuckDB), événements JSON versionnés, clé `vehicle_id` |
| **Voie froide** | Archiver, préparer, apprendre | Structured Streaming vers HDFS (Bronze), Spark SQL (indicateurs, Silver, Gold), Spark ML (3 modèles, tuning) |
| **Voie chaude** | Prédire en continu | Structured Streaming qui charge le modèle au démarrage et prédit sur `scania.live` |
| **Restitution** | Stocker et afficher | PostgreSQL (prédictions, indicateurs, métriques) et Grafana |

**Topics Kafka**

| Topic | Rôle |
|---|---|
| `scania.readouts` | Historique d'entraînement, archivé dans HDFS (Bronze) |
| `scania.live` | Camions de test rejoués pour la démonstration et l'inférence |
| `scania.alerts` | Alertes de risque (prévu pour une version 2) |

## Stack et versions

| Couche | Technologie | Version | Configuration |
|---|---|---|---|
| Ingestion | Apache Kafka (KRaft) | 3.9.0 | 1 broker, 3 topics de 3 partitions, volume persistant |
| Ingestion | Producteur Python | Python 3.11, confluent-kafka 2.6.1, DuckDB 1.1.3 | `acks=all`, idempotence, compression zstd |
| Supervision | Kafka UI | 0.7.2 | Inspection des topics et des messages |
| Stockage | Apache Hadoop HDFS | 3.3.6 | 1 NameNode + 2 DataNodes, réplication 2, un volume par nœud |
| Calcul | Apache Spark (standalone) | 3.5.3 | 1 master + 2 workers (2 cœurs, 2 Go) + 1 client ; image `scania-spark` avec numpy, pandas, pyarrow, psycopg2 |
| Restitution | PostgreSQL | 16.4 | Prédictions (clé primaire `event_id`), indicateurs, métriques |
| Visualisation | Grafana | 11.3.0 | Source de données et tableau de bord provisionnés automatiquement |

## Prérequis

- **Docker Desktop** avec Docker Compose v2 (sous Windows : backend WSL2).
- **RAM** : 12 à 16 Go recommandés (sinon, réduire `SPARK_WORKER_MEMORY` à `1g` dans `docker-compose.yml`).
- **Disque** : environ 10 Go libres pour Docker, plus 1,7 Go pour les données.
- **Ports libres** : 3001, 5434, 7077, 8085, 8090, 8091, 8092, 9092, 9870.

## Lancement pas à pas

Toutes les commandes se lancent depuis la racine du dépôt. Les traitements Spark sont soumis au cluster depuis le conteneur `spark-client`.

### 1. Récupérer le projet et configurer les secrets

```bash
git clone https://github.com/douasmhmd/scania-bigdata-platform.git
cd scania-bigdata-platform
cp .env.example .env          # Windows : copy .env.example .env
```

Dans `.env`, remplacer les valeurs `change_me` de `POSTGRES_PASSWORD` et `GRAFANA_ADMIN_PASSWORD`. Ce fichier n'est jamais versionné.

### 2. Télécharger les données (non versionnées)

Linux / macOS :

```bash
mkdir -p data/raw
curl -L -o data/raw/scania.zip "https://api.researchdata.se/dataset/2024-34/3/file/zip"
unzip data/raw/scania.zip -d data/raw && rm data/raw/scania.zip
```

Windows (cmd) :

```
curl.exe -L -o data\raw\scania.zip "https://api.researchdata.se/dataset/2024-34/3/file/zip"
tar -xf data\raw\scania.zip -C data\raw
del data\raw\scania.zip
```

Les CSV doivent se trouver dans `data/raw/2024-34-3/data/` (environ 1,5 Go).

### 3. Démarrer le cluster

```bash
docker compose up -d --build
docker compose build producer
docker compose ps
```

Tous les services doivent être `Up`, sauf `kafka-init`, qui crée les topics puis s'arrête (`Exited (0)`).

| Interface | URL | Vérification attendue |
|---|---|---|
| Kafka UI | http://localhost:8085 | Cluster `scania`, 3 topics |
| HDFS NameNode | http://localhost:9870 | 2 DataNodes *In Service* |
| Spark Master | http://localhost:8090 | 2 workers *ALIVE* |
| Grafana | http://localhost:3001 | Connexion `admin` / `GRAFANA_ADMIN_PASSWORD` |

### 4. Constituer l'historique dans HDFS (voie froide)

**a. Archivage Bronze.** Dans un terminal dédié, lancer le job Structured Streaming qui archive le topic `scania.readouts` dans HDFS (Parquet, avec checkpoint pour la reprise) :

```bash
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.cores.max=2 --conf spark.executor.memory=1g /opt/app/streaming/bronze_ingest.py
```

**b. Publication de l'historique.** Dans un autre terminal, publier tous les relevés d'entraînement (environ 1,1 million d'événements, 3 à 5 minutes) :

```bash
docker compose run --rm producer
```

| Option du producteur | Rôle | Défaut |
|---|---|---|
| `--file` | Fichier source (dans `/data`) | `train_operational_readouts.csv` |
| `--topic` | Topic de destination | `scania.readouts` |
| `--vehicles N` | Limiter aux N premiers camions | tous |
| `--limit N` | Nombre maximal d'événements | tous |
| `--rate N` | Débit en événements par seconde | maximum |

**c. Fichiers de référence.** Copier les labels et les spécifications dans HDFS :

```bash
docker exec namenode hdfs dfs -mkdir -p /lakehouse/reference
for f in train_tte train_specifications validation_labels validation_specifications test_labels test_specifications; do
  docker cp "data/raw/2024-34-3/data/$f.csv" "namenode:/tmp/$f.csv"
done
docker exec namenode bash -c "hdfs dfs -put -f /tmp/*.csv /lakehouse/reference/ && rm /tmp/*.csv"
```

Sous Windows PowerShell, remplacer la boucle par :

```powershell
foreach ($f in "train_tte","train_specifications","validation_labels","validation_specifications","test_labels","test_specifications") { docker cp "data\raw\2024-34-3\data\$f.csv" "namenode:/tmp/$f.csv" }
```

**d. Indicateurs Spark SQL :**

```bash
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=2 --conf spark.executor.memory=1g /opt/app/batch/indicators.py
```

### 5. Préparer les données et entraîner le modèle (Spark ML)

Quand l'historique est complet (`docker exec namenode hdfs dfs -du -s -h /lakehouse/bronze/readouts` affiche environ 695 Mo), arrêter le job Bronze pour libérer le cluster. Le checkpoint permet de le reprendre plus tard sans doublon.

```bash
docker compose restart spark-client
```

Puis enchaîner, dans l'ordre :

```bash
# Silver : dedoublonnage, mise a plat des 105 variables, jointure des specifications
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.memory=1500m --conf spark.sql.shuffle.partitions=24 /opt/app/batch/silver.py

# Gold : labels avec censure (horizon 48 pas), decoupage par camion 70 / 15 / 15
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.memory=1500m --conf spark.sql.shuffle.partitions=24 /opt/app/batch/gold.py

# Comparaison de LR, RF et GBT face a une reference naive
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.memory=1500m --conf spark.driver.memory=2g --conf spark.sql.shuffle.partitions=24 --py-files /opt/app/batch/ml_common.py /opt/app/batch/train_compare.py

# Tuning du GBT, choix du seuil, evaluation sur le test, sauvegarde du modele (20 a 40 min)
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.memory=1500m --conf spark.driver.memory=2g --conf spark.sql.shuffle.partitions=24 --py-files /opt/app/batch/ml_common.py /opt/app/batch/tune_and_save.py
```

Le modèle est sauvegardé dans `/models/scania_pdm/v1` (HDFS), avec ses préparations et son seuil de décision. Ses métadonnées sont dans `/models/scania_pdm/v1_metadata`.

### 6. Exporter les indicateurs et les métriques vers PostgreSQL

```bash
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.postgresql:postgresql:42.7.4 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.cores.max=2 --conf spark.executor.memory=1g /opt/app/batch/export_indicators.py
```

### 7. Lancer l'inférence en temps réel (voie chaude)

Dans un terminal dédié, lancer le job d'inférence. Il charge le modèle au démarrage, lit `scania.live` et écrit les prédictions dans PostgreSQL toutes les 5 secondes :

```bash
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy2 --conf spark.cores.max=2 --conf spark.executor.memory=1g /opt/app/streaming/inference.py
```

Attendre la ligne `Modele v1 charge : 106 numeriques, 8 categorielles`, puis, dans un autre terminal, rejouer des camions du jeu de test, jamais vus par le modèle :

```bash
docker compose run --rm producer --file /data/test_operational_readouts.csv --topic scania.live --vehicles 200 --rate 50
```

Le terminal d'inférence affiche une ligne par micro-lot, par exemple `Lot 12 : 247 predictions, 74 alertes`.

### 8. Ouvrir le tableau de bord

Sur http://localhost:3001 : *Dashboards → SCANIA → SCANIA – Maintenance prédictive*.

Le tableau de bord est créé automatiquement au démarrage (`infra/grafana/provisioning`) et s'actualise toutes les 5 secondes. Il contient sept panneaux : prédictions traitées, alertes émises, camions suivis, délai moyen de bout en bout, débit dans le temps, camions les plus à risque et comparaison des modèles.

## Résultats

### Données (Spark SQL)

| Indicateur | Valeur |
|---|---|
| Événements archivés dans Bronze | 1 123 821, dont 1 369 doublons identifiés par `event_id` |
| Camions | 23 550, tous avec un label |
| Relevés par camion | de 5 à 303 (médiane 43) |
| Camions réparés pendant l'étude | 2 272 (9,65 %) |
| Valeurs manquantes | au maximum 0,86 % par variable |

### Préparation (Silver et Gold)

- **Silver** : 1 122 452 relevés uniques, 116 colonnes.
- **Gold** : un relevé est positif si la réparation survient dans les 48 pas suivants. Les derniers relevés des camions non réparés sont **exclus**, car leur avenir est inconnu (censure) : 203 137 relevés écartés.
- **Découpage par camion** (70 / 15 / 15), pour qu'un même camion ne soit jamais à la fois en entraînement et en test. Taux de positifs : environ 3 %.

### Modèles (validation, seuil 0,5)

| Modèle | Précision | Rappel | F1 | PR-AUC |
|---|---|---|---|---|
| Référence (toujours « pas de panne ») | 0 | 0 | 0 | – |
| Régression logistique | 0,080 | 0,701 | 0,144 | 0,112 |
| Random Forest | 0,078 | 0,682 | 0,141 | 0,113 |
| **GBT** | **0,083** | **0,707** | **0,149** | **0,129** |

### Modèle final (test, camions jamais vus)

GBT réglé (`maxDepth=4`, `maxIter=30`), avec un seuil de **0,75** choisi sur la validation pour maximiser le F1.

| TP | FP | FN | TN | Précision | Rappel | F1 | PR-AUC |
|---|---|---|---|---|---|---|---|
| 1 767 | 11 504 | 2 407 | 122 355 | 0,133 | 0,423 | 0,203 | 0,126 |

- Un modèle aléatoire obtiendrait un PR-AUC d'environ 0,03 : le GBT fait environ **4 fois mieux**.
- Les résultats de validation et de test sont proches : pas de surapprentissage.
- Un **faux négatif** est une réparation non anticipée (panne en route, coûteuse) ; un **faux positif**, une inspection inutile (coût modéré). Le seuil reste une décision métier : un exploitant peut l'abaisser pour détecter davantage de pannes.

### Temps réel

| Mesure | Résultat |
|---|---|
| Délai moyen de bout en bout | 3,4 à 3,7 s (de l'émission à l'écriture en base) |
| Débit | environ 245 prédictions par micro-lot de 5 s, au rythme du flux |
| Idempotence | 400 camions envoyés, dont 200 déjà traités : 23 166 relevés, 23 166 prédictions |
| Reprise après panne | Job interrompu puis relancé en plein flux : 32 149 relevés publiés, 32 149 prédictions, 600 camions |

## Fiabilité

| Garantie | Mécanisme |
|---|---|
| Pas de perte à l'émission | `acks=all` et idempotence du producteur |
| Ordre des relevés par camion | Clé Kafka `vehicle_id` : un camion, une partition |
| Tolérance à la perte d'un DataNode | Réplication HDFS 2 |
| Exactly-once vers HDFS | Checkpoint Structured Streaming et journal `_spark_metadata` |
| Exactly-once vers PostgreSQL | Une transaction par micro-lot : insertion avec `ON CONFLICT (event_id) DO NOTHING` et table `committed_batches` |
| Pas de fuite d'information | Aucune information future dans les variables, découpage par camion |
| Même préparation à l'entraînement et à l'inférence | Préparations incluses dans le `PipelineModel` ; liste des variables lue dans le modèle sauvegardé |

## Vérifications utiles

```bash
# Topics et nombre d'evenements par partition
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --exclude-internal
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic scania.readouts

# HDFS : DataNodes actifs et volume de la couche Bronze
docker exec namenode hdfs dfsadmin -report
docker exec namenode hdfs dfs -du -s -h /lakehouse/bronze/readouts

# PostgreSQL : predictions, alertes et camions suivis
docker exec postgres psql -U scania -d scania -c "SELECT COUNT(*) AS predictions, SUM(prediction) AS alertes, COUNT(DISTINCT vehicle_id) AS camions FROM predictions;"

# Test Spark -> HDFS execute sur le cluster
docker exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/app/tests/spark_hdfs_smoke.py
```

Les preuves d'exécution (captures et sorties de commandes) sont dans [`docs/captures/`](docs/captures/).

## Dépannage

| Symptôme | Solution |
|---|---|
| `port is already allocated` | Un autre conteneur utilise le port : `docker ps`, puis arrêter ce conteneur ou changer le port côté hôte dans `docker-compose.yml` |
| `access permissions` sur un port (Windows) | Port réservé par Hyper-V / WSL : choisir un autre port côté hôte |
| Un job Spark ne démarre pas, faute de cœurs | Un autre job occupe le cluster : le limiter avec `spark.cores.max`, ou l'arrêter avec le lien *(kill)* sur http://localhost:8090 |
| Erreur de lecture HDFS juste après un redémarrage | Le NameNode est encore en mode sans échec : attendre que `docker exec namenode hdfs dfsadmin -safemode get` affiche `OFF` |
| Arrêter un job streaming sous Windows | Lien *(kill)* sur http://localhost:8090, ou `docker compose restart spark-client` |

## Arrêt

```bash
docker compose down      # arrete le cluster, conserve les donnees (volumes)
docker compose down -v   # supprime aussi les volumes : toutes les donnees sont effacees
```

## Structure du dépôt

```
infra/
  hadoop/       core-site.xml, hdfs-site.xml (partages par HDFS et Spark)
  spark/        Dockerfile et dependances Python de l'image scania-spark
  postgres/     init.sql (tables et vue de restitution)
  grafana/      source de donnees et tableau de bord provisionnes
ingestion/      producteur Kafka (Dockerfile, producer.py, requirements.txt)
streaming/      bronze_ingest.py (archivage), inference.py (prediction temps reel)
batch/          indicators.py, silver.py, gold.py, ml_common.py,
                train_compare.py, tune_and_save.py, export_indicators.py
tests/          spark_hdfs_smoke.py
docs/           architecture, captures, documents du projet
data/           donnees locales, ignorees par Git
docker-compose.yml, .env.example
```

## Limites et perspectives

- **Relevés vus isolément** : le modèle n'exploite pas encore l'évolution d'un camion dans le temps. Une version 2 calculerait les variations entre relevés successifs, avec un traitement avec état en streaming.
- **Évaluation par relevé** : l'évaluation officielle du jeu de données se fait par camion (dernier relevé comparé à `test_labels.csv`).
- **Cluster simulé** : un seul broker Kafka, et des DataNodes qui partagent le même disque physique.
- **Variables anonymisées** : pas d'interprétation physique possible des signaux.

## Données et licence

**SCANIA Component X Dataset** (version 3), Swedish National Data Service, licence **CC BY 4.0**, DOI [10.5878/bnh5-ka77](https://doi.org/10.5878/bnh5-ka77).

Kharazian Z., Lindgren T., Magnússon S., Steinert O., Andersson Reyna O. (2025). *SCANIA Component X dataset: a real-world multivariate time series dataset for predictive maintenance*. Scientific Data 12, 493. [doi:10.1038/s41597-025-04802-6](https://doi.org/10.1038/s41597-025-04802-6)

## Équipe

- Mohamed Douas
- Omar Boulahjour
