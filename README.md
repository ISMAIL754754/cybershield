# CyberShield — Détection d'intrusions réseau en temps réel (Big Data)

Plateforme Big Data de classification multiclasse des flux réseau (trafic normal / catégories d'attaques) sur **CICIDS2017**,
basée sur **Kafka, HDFS, Spark, Spark SQL, Spark ML et Spark Structured Streaming**.

![Architecture](docs/architecture.png)

## Équipe
| Étudiant | Nom et prénom |
|---|---|
| 1 | Ismail Binar |
| 2 | Ahmed ECHIHI |
| 3 | … |
| 4 | … |

## Avancement
- [x] Cluster Docker : Spark (1 master + 2 workers), HDFS (1 NameNode + 2 DataNodes, réplication 2, volumes distincts)
- [x] Ingestion : Kafka (KRaft) + producteur Python rejouant CICIDS2017
- [x] Archivage Kafka → HDFS (Parquet) via Spark Structured Streaming
- [x] Analyse batch : parsing du JSON archivé, jeu typé, indicateurs Spark SQL (`batch/01_explore.py`)
- [ ] Spark ML (`batch/02_train.py`) : baseline, régression logistique et arbre de décision évalués ; Random Forest, tuning et sauvegarde du modèle en cours
- [ ] Inférence streaming + base de restitution + dashboard (semaine 4)

## Prérequis
- Docker Desktop (Compose v2), ≥ 8 Go de RAM alloués, ~10 Go de disque
- Dataset CICIDS2017 (Kaggle) : placer les CSV dans `./data/` (non versionnés)
- Python 3 avec `pandas` (uniquement pour créer l'échantillon, voir plus bas)
- Versions fixées dans `.env.example` : Hadoop 3.2.1, Spark 3.5.1, Kafka 3.7.0

## Lancement
```bash
cp .env.example .env
make up            # cluster HDFS + Spark + Kafka (+ création du topic network-flows)
make hdfs-init     # répertoires /cybershield/{raw,checkpoints,models}
make check         # 2 DataNodes vivants, dfs.replication = 2
make topics        # 3 partitions sur network-flows
```
Interfaces : HDFS http://localhost:9870 · Spark http://localhost:8080 (2 workers attendus) · Kafka (hôte) `localhost:9094`

**Sous Windows sans `make`** : `copy .env.example .env`, puis lancer directement les commandes `docker compose ...`
de chaque cible du `Makefile` (ou utiliser Git Bash / WSL). Les commandes ci-dessous sont données en version
`docker compose` pour fonctionner partout.

## Constitution de l'historique (échantillon)
Le fichier complet CICIDS2017 (~2,8 M de lignes, trié par jour) est trop lent à rejouer sur un poste de travail et
commence par du trafic normal uniquement. Le script `ingestion/make_sample.py` crée `data/sample.csv`, un échantillon
stratifié et mélangé :
- `BENIGN` plafonné à 100 000 lignes, chaque classe d'attaque plafonnée à 30 000 (les classes rares sont gardées en entier) ;
- lignes sans label supprimées, labels nettoyés, graine fixe (42).

```bash
python ingestion/make_sample.py     # à lancer depuis la racine ; lit data/combinenew.csv
mkdir data_full && mv data/combinenew.csv data_full/   # ne laisser que sample.csv dans ./data
```
Limite : l'échantillon est moins déséquilibré que le trafic réel. Les classes `Heartbleed` (11), `Web Attack Sql Injection`
(21) et `Infiltration` (36) restent trop rares pour des métriques fiables.

## Ingestion
```bash
make produce       # rejoue ./data/*.csv vers Kafka (200 évts/s par défaut)
make peek          # affiche 5 messages
make archive       # Spark Structured Streaming : Kafka -> HDFS Parquet (cluster Spark)
docker compose exec namenode hdfs dfs -ls -R /cybershield/raw/flows | head
```
Équivalents `docker compose` :
```bash
docker compose --profile producer run --rm producer --rate 5000
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy --conf spark.driver.host=spark-master \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /opt/cybershield/ingestion/archive_to_hdfs.py
```
Options du producteur : `--rate`, `--limit`, `--loop`, `--drop-label` (voir `ingestion/producer.py`).
Exemple de test rapide : `docker compose --profile producer run --rm producer --limit 5000 --rate 500`.

Quand le producteur a fini, laisser l'archivage vider son retard, vérifier que la taille ne bouge plus
(`hdfs dfs -du -h /cybershield/raw/flows`), puis **arrêter l'archivage avec Ctrl+C** : il occupe les 4 cœurs du cluster
et bloquerait les jobs batch.

Contrôle d'intégrité : la somme des offsets Kafka doit être égale au nombre de lignes archivées.
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic network-flows
```
Sur notre exécution : 222 297 événements des deux côtés, aucun doublon.

## Analyse batch (Spark SQL)
Un seul job Spark à la fois : chaque application réserve par défaut les 4 cœurs.
```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy --conf spark.driver.host=spark-master /opt/cybershield/batch/01_explore.py
```
`01_explore.py` lit le Parquet archivé (le message est conservé en JSON brut), infère le schéma, parse le JSON,
normalise les labels, supprime les doublons sur `event_id` et écrit :
- le jeu typé dans `/cybershield/curated/flows` ;
- les indicateurs Spark SQL (par classe, par port de destination) dans `/cybershield/curated/indicators`.

## Entraînement Spark ML
Prérequis : `pyspark.ml` a besoin de `numpy` dans les conteneurs Spark, absent de l'image. À refaire après chaque
recréation des conteneurs (à intégrer à terme dans un Dockerfile) :
```bash
docker compose exec -u root spark-master bash -c "apt-get update && apt-get install -y python3-numpy"
docker compose exec -u root spark-worker-1 bash -c "apt-get update && apt-get install -y python3-numpy"
docker compose exec -u root spark-worker-2 bash -c "apt-get update && apt-get install -y python3-numpy"
```
Lancement :
```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy --conf spark.driver.host=spark-master /opt/cybershield/batch/02_train.py
```
- Tâche : classification multiclasse de la colonne `label` (15 classes) sur 77 variables numériques.
- Exclues des variables explicatives : `event_id`, `event_time`, `source_file`, `ingest_date`, `kafka_ts`,
  `fwd_header_length_1` (doublon exact de `fwd_header_length`) et `label` (cible).
- Pipeline Spark : `StringIndexer` (cible), `Imputer` (médiane), `VectorAssembler`, `StandardScaler`, puis le modèle.
  Le pipeline complet est sauvegardé afin que l'inférence streaming applique les mêmes préparations.
- Découpage 80 % / 20 % (graine 42), transformations ajustées sur l'entraînement uniquement.
- Comparaison : baseline (classe majoritaire), régression logistique, arbre de décision, Random Forest ;
  réglage d'un seul modèle (Random Forest, grille `numTrees` × `maxDepth`).

Résultats sur le jeu de test (44 144 flux) :

| Modèle | Exactitude | F1 pondéré |
|---|---|---|
| Baseline (majoritaire) | 0,4404 | 0,2693 |
| Régression logistique | 0,8461 | 0,8260 |
| Arbre de décision | 0,9887 | 0,9875 |
| Random Forest | en cours | en cours |
| Random Forest réglé | en cours | en cours |

Le modèle retenu sera sauvegardé dans `/cybershield/models/` (version `rf_v1` avec ses métriques).

## Format d'un événement
Colonnes CICIDS2017 normalisées en snake_case (`flow_duration`, `destination_port`, … `label`) + `event_id` (UUID),
`event_time` (UTC), `source_file`. `Infinity`/`NaN` → `null`. À l'archivage s'ajoutent `kafka_ts` et `ingest_date`
(partitionnement HDFS par jour d'ingestion : deux dossiers sont normaux si le chargement passe minuit).

## Structure
```
/infra  /ingestion  /batch  /streaming  /dashboard  /docs  /data
```
`data/` et `data_full/` ne sont pas versionnés (CSV volumineux).

## Dépannage
- `make reset` supprime conteneurs **et** volumes (HDFS/Kafka repartent de zéro).
- DataNode absent : `docker compose logs datanode1` ; vérifier la RAM allouée à Docker.
- Workers Spark absents de l'UI : `docker compose logs spark-worker-1`.
- Kafka `unhealthy` au premier démarrage (machine saturée par les téléchargements) : `docker compose restart kafka`, puis `docker compose up -d`.
- Application Spark en `WAITING` avec 0 cœur : une autre application occupe les 4 cœurs. La tuer depuis http://localhost:8080 (lien `kill`), ou arrêter l'archivage avec Ctrl+C.
- `ModuleNotFoundError: numpy` pendant l'entraînement : installer `python3-numpy` sur le master et les deux workers (voir ci-dessus).
- Executors perdus pendant l'entraînement (workers à 2 Gio) : relancer les workers (`docker compose restart spark-worker-1 spark-worker-2`) et alléger les modèles (moins d'arbres, grille réduite).
