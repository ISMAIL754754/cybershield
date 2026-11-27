"""
02_train.py - Classification multiclasse CICIDS2017 avec Spark ML
- split train/test (transformations apprises sur le train uniquement, via Pipeline)
- baseline (classe majoritaire)
- 3 modeles : Regression logistique, Arbre de decision, Random Forest
- tuning du Random Forest (TrainValidationSplit)
- metriques + matrice de confusion, sauvegarde du PipelineModel
"""
import json
from pyspark.sql import SparkSession, functions as F
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, VectorAssembler, StandardScaler, StringIndexer, IndexToString
from pyspark.ml.classification import LogisticRegression, DecisionTreeClassifier, RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit

RAW = "hdfs://namenode:9000/cybershield/curated/flows"  # jeu type produit par 01_explore.py
MODEL_PATH = "hdfs://namenode:9000/cybershield/models/rf_v1"
METRICS_PATH = "hdfs://namenode:9000/cybershield/models/rf_v1_metrics"
SEED = 42
# colonnes qui ne sont PAS des features (identifiants, temps, partition, cible)
EXCLUDE = {"event_id", "event_time", "source_file", "ingest_date", "kafka_ts", "label",
           "fwd_header_length_1"}  # doublon de fwd_header_length

spark = (SparkSession.builder.appName("cybershield-02-train")
         .config("spark.sql.shuffle.partitions", "16")      # 200 par defaut = trop pour 222k lignes
         .config("spark.network.timeout", "600s")
         .config("spark.executor.heartbeatInterval", "60s")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(RAW)
# nettoyage : label normalise, doublons Kafka (at-least-once) retires, label requis
df = df.withColumn("label", F.trim(F.regexp_replace("label", r"[^\x20-\x7E]+", "-")))
df = df.dropDuplicates(["event_id"]).filter(F.col("label").isNotNull() & (F.col("label") != ""))
feat_cols = [c for c in df.columns if c not in EXCLUDE]
for c in feat_cols:                       # tout en double pour Imputer/Assembler
    df = df.withColumn(c, F.col(c).cast("double"))
print(f"{len(feat_cols)} features, {df.count()} lignes")

train, test = df.randomSplit([0.8, 0.2], seed=SEED)
train.persist(StorageLevel.MEMORY_AND_DISK); test.persist(StorageLevel.MEMORY_AND_DISK)  # deborde sur disque au lieu de saturer la RAM
print(f"train={train.count()}  test={test.count()}")

# --- Etapes de preparation (apprises sur le train uniquement) -----------
indexer = StringIndexer(inputCol="label", outputCol="label_idx", handleInvalid="skip")
imputer = Imputer(strategy="median", inputCols=feat_cols,
                  outputCols=[c + "_imp" for c in feat_cols])
assembler = VectorAssembler(inputCols=[c + "_imp" for c in feat_cols],
                            outputCol="features_raw", handleInvalid="keep")
scaler = StandardScaler(inputCol="features_raw", outputCol="features")

def evaluate(pred, name):
    res = {"model": name}
    for m in ["accuracy", "weightedPrecision", "weightedRecall", "f1"]:
        res[m] = MulticlassClassificationEvaluator(
            labelCol="label_idx", predictionCol="prediction", metricName=m).evaluate(pred)
    print(f"{name:28s} acc={res['accuracy']:.4f} prec={res['weightedPrecision']:.4f} "
          f"rec={res['weightedRecall']:.4f} f1={res['f1']:.4f}", flush=True)
    return res

results = []

# --- Baseline : toujours la classe majoritaire --------------------------
prep = Pipeline(stages=[indexer]).fit(train)
major = prep.stages[0].labels[0]
print(f"\nBaseline : toujours predire '{major}'")
base_pred = prep.transform(test).withColumn("prediction", F.lit(0.0))
results.append(evaluate(base_pred, "Baseline (majoritaire)"))

# --- 3 techniques ML ----------------------------------------------------
candidates = {
    "LogisticRegression": LogisticRegression(featuresCol="features", labelCol="label_idx",
                                             maxIter=30, regParam=0.01),
    "DecisionTree": DecisionTreeClassifier(featuresCol="features", labelCol="label_idx",
                                           maxDepth=10, seed=SEED),
    "RandomForest": RandomForestClassifier(featuresCol="features", labelCol="label_idx",
                                           numTrees=20, maxDepth=10, seed=SEED),
}
for name, clf in candidates.items():
    model = Pipeline(stages=[indexer, imputer, assembler, scaler, clf]).fit(train)
    results.append(evaluate(model.transform(test), name))

# --- Tuning d'un seul modele : Random Forest ----------------------------
# Grille evaluee sur 50 % du train (cout reduit), puis le meilleur jeu de
# parametres est reentraine sur tout le train.
rf = RandomForestClassifier(featuresCol="features", labelCol="label_idx", seed=SEED)
grid = (ParamGridBuilder()
        .addGrid(rf.numTrees, [20, 40])
        .addGrid(rf.maxDepth, [8, 12])
        .build())
tvs = TrainValidationSplit(
    estimator=Pipeline(stages=[indexer, imputer, assembler, scaler, rf]),
    estimatorParamMaps=grid,
    evaluator=MulticlassClassificationEvaluator(labelCol="label_idx", metricName="f1"),
    trainRatio=0.8, seed=SEED)
print("\nTuning RandomForest (grille numTrees x maxDepth, sur 50 % du train)...", flush=True)
tuned = tvs.fit(train.sample(False, 0.5, SEED))
for pm, sc in zip(grid, tuned.validationMetrics):
    print({p.name: v for p, v in pm.items()}, "-> F1 validation =", round(sc, 4), flush=True)
best_rf = tuned.bestModel.stages[-1]
best_trees, best_depth = best_rf.getNumTrees, best_rf.getMaxDepth()
print(f"Meilleurs parametres : numTrees={best_trees}, maxDepth={best_depth}", flush=True)

final_rf = RandomForestClassifier(featuresCol="features", labelCol="label_idx", seed=SEED,
                                  numTrees=best_trees, maxDepth=best_depth)
best = Pipeline(stages=[indexer, imputer, assembler, scaler, final_rf]).fit(train)
pred = best.transform(test)
results.append(evaluate(pred, "RandomForest (tune)"))

# --- Matrice de confusion et metriques par classe -----------------------
labels = best.stages[0].labels
print("\n===== MATRICE DE CONFUSION (lignes=reel, colonnes=predit) =====")
cm = (pred.groupBy("label_idx").pivot("prediction", [float(i) for i in range(len(labels))])
          .count().na.fill(0).orderBy("label_idx").collect())
print("Index -> classe :", dict(enumerate(labels)))
print("reel\\predit " + " ".join(f"{i:>7d}" for i in range(len(labels))))
for r in cm:
    print(f"{int(r['label_idx']):>11d} " + " ".join(f"{int(r[str(float(i))]):>7d}" for i in range(len(labels))))

print("\n===== PRECISION / RAPPEL / F1 PAR CLASSE =====")
rows = pred.groupBy("label_idx", "prediction").count().collect()
for i, lab in enumerate(labels):
    tp = sum(r["count"] for r in rows if r["label_idx"] == i and r["prediction"] == i)
    fn = sum(r["count"] for r in rows if r["label_idx"] == i and r["prediction"] != i)
    fp = sum(r["count"] for r in rows if r["label_idx"] != i and r["prediction"] == i)
    p = tp / (tp + fp) if tp + fp else 0.0
    r_ = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * p * r_ / (p + r_) if p + r_ else 0.0
    print(f"{lab:35s} P={p:.3f} R={r_:.3f} F1={f1:.3f}  (support={tp+fn})")

# --- Sauvegarde ---------------------------------------------------------
best.write().overwrite().save(MODEL_PATH)
spark.createDataFrame([(json.dumps(results),)], ["metrics_json"]) \
     .write.mode("overwrite").json(METRICS_PATH)
print(f"\nPipeline sauvegarde dans {MODEL_PATH}")
spark.stop()