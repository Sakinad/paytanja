from pyspark.sql.functions import (from_json, col, to_timestamp, lit, window,
                                   count, collect_list, explode, to_json, struct)
from common.spark import session
from config import BOOTSTRAP, CHECKPOINTS

# Pas de fraude_injectee ici : les règles ne doivent jamais le lire
SCHEMA = """tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
            lat DOUBLE, lon DOUBLE, commercant_id STRING, event_time STRING"""

spark = session("paytanja_alertes")
spark.sparkContext.setLogLevel("WARN")

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

tx = (brut.select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
          .select("d.*")
          .filter(col("tx_id").isNotNull()
                  & col("carte_id").isNotNull()
                  & col("event_time").isNotNull())
          .withColumn("event_time", to_timestamp("event_time"))
          .withWatermark("event_time", "10 seconds"))

# Règle 1 : montant anormal
moyennes = spark.read.table("lake.gold.moyenne_carte").select("carte_id", "montant_moyen")

alertes_montant = (tx.join(moyennes, "carte_id", "inner")
    .filter(col("montant") > 10 * col("montant_moyen"))
    .select("tx_id", lit("montant_anormal").alias("regle"), lit(1.0).alias("score")))

# Règle 2 : rafale
# Règle 2 : rafale (plus de 5 paiements par carte dans une fenêtre d'une minute)
rafale = (tx.groupBy(window("event_time", "1 minute"), "carte_id")
    .agg(count("*").alias("n"), collect_list("tx_id").alias("ids"))
    .filter(col("n") > 5)
    .select(explode("ids").alias("tx_id"),
            lit("rafale").alias("regle"),
            lit(1.0).alias("score")))
# Publication des alertes
requete_alertes = (alertes_montant.union(rafale)
    .selectExpr("tx_id AS key", "to_json(struct(tx_id, regle, score)) AS value")
    .writeStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("topic", "alertes")
    .option("checkpointLocation", f"{CHECKPOINTS}/alertes")
    .outputMode("append")
    .trigger(processingTime="2 seconds")
    .start())

import os, sys
try:
    spark.streams.awaitAnyTermination()
except Exception as e:
    print(f"[alertes] requete tombee : {str(e)[:300]}", file=sys.stderr, flush=True)
finally:
    for q in spark.streams.active:
        try:
            q.stop()
        except Exception:
            pass
os._exit(1)
