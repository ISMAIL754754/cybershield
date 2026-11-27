"""Exploration de l'historique CyberShield (HDFS Parquet) : parsing JSON, qualité, indicateurs Spark SQL.
Le Parquet archivé contient les colonnes Kafka (event_id, json, topic, partition, offset, kafka_ts, ingest_date).
Les features et le label sont dans la colonne texte 'json' : on la parse une fois et on ecrit un jeu type
dans /cybershield/curated/flows, relu ensuite par 02_train.py."""
from pyspark.sql import SparkSession, functions as F

RAW = "hdfs://namenode:9000/cybershield/raw/flows"
CURATED = "hdfs://namenode:9000/cybershield/curated/flows"

spark = SparkSession.builder.appName("cybershield-explore").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = spark.read.parquet(RAW)

# --- Parsing du JSON : schema infere sur l'historique, puis from_json ------
schema = spark.read.json(raw.select("json").rdd.map(lambda r: r[0])).schema
parsed = (raw.select(F.from_json("json", schema).alias("e"), "ingest_date", "kafka_ts")
             .select("e.*", "ingest_date", "kafka_ts"))

# nettoyage : label normalise (caracteres non ASCII), doublons Kafka retires
parsed = parsed.withColumn("label", F.trim(F.regexp_replace("label", r"[^\x20-\x7E]+", "-")))
n_avant = parsed.count()
df = parsed.dropDuplicates(["event_id"]).filter(F.col("label").isNotNull() & (F.col("label") != ""))
df = df.cache()

print("=== Schema ===")
df.printSchema()

print("=== Volume ===")
total = df.count()
print("Lignes brutes archivees :", n_avant)
print("Lignes apres dedoublonnage :", total, "| Colonnes :", len(df.columns))
print("event_id distincts :", df.select("event_id").distinct().count())

print("=== Répartition des classes ===")
(df.groupBy("label").count()
   .withColumn("pct", F.round(F.col("count") / total * 100, 3))
   .orderBy(F.desc("count")).show(30, truncate=False))

print("=== Valeurs nulles (colonnes concernées) ===")
nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
print({c: n for c, n in nulls.items() if n > 0} or "aucune")

print("=== Redondance fwd_header_length / fwd_header_length_1 ===")
if "fwd_header_length_1" in df.columns:
    print("lignes différentes :", df.filter(F.col("fwd_header_length") != F.col("fwd_header_length_1")).count())

print("=== Indicateurs par type de trafic (Spark SQL) ===")
df.createOrReplaceTempView("flows")
by_label = spark.sql("""
    SELECT label,
           COUNT(*)                          AS n,
           ROUND(AVG(flow_duration), 1)      AS duree_moy,
           ROUND(AVG(total_fwd_packets), 1)  AS paquets_fwd_moy,
           ROUND(AVG(flow_bytes_s), 1)       AS octets_s_moy
    FROM flows GROUP BY label ORDER BY n DESC
""")
by_label.show(30, truncate=False)

print("=== Top 10 ports de destination ===")
top_ports = spark.sql("""
    SELECT destination_port, COUNT(*) AS n,
           SUM(CASE WHEN label <> 'BENIGN' THEN 1 ELSE 0 END) AS n_attaques
    FROM flows GROUP BY destination_port ORDER BY n DESC LIMIT 10
""")
top_ports.show()

# --- Ecriture du jeu type + indicateurs (reutilises par ML et base de restitution)
df.write.mode("overwrite").parquet(CURATED)
by_label.write.mode("overwrite").parquet("hdfs://namenode:9000/cybershield/curated/indicators/by_label")
top_ports.write.mode("overwrite").parquet("hdfs://namenode:9000/cybershield/curated/indicators/top_ports")
print("Jeu type ecrit dans", CURATED)

spark.stop()