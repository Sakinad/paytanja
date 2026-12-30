from pyspark.sql.functions import from_json, col, to_timestamp
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from common.spark import session
from config import BOOTSTRAP, CHECKPOINTS, CASSANDRA_HOTE

# fraude_injectee et scenario sont conservés pour l'évaluation (Bronze), jamais pour les règles
SCHEMA = """tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
            lat DOUBLE, lon DOUBLE, commercant_id STRING, event_time STRING,
            fraude_injectee BOOLEAN, scenario STRING"""

spark = session("paytanja_stockage")
spark.sparkContext.setLogLevel("WARN")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.transactions (
    tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
    lat DOUBLE, lon DOUBLE, commercant_id STRING,
    event_time TIMESTAMP, fraude_injectee BOOLEAN, scenario STRING
) USING iceberg PARTITIONED BY (days(event_time))""")
# Table créée avant l'ajout du champ scenario : on ajoute la colonne
if "scenario" not in spark.table("lake.bronze.transactions").columns:
    spark.sql("ALTER TABLE lake.bronze.transactions ADD COLUMN scenario STRING")

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 2000)
        .option("failOnDataLoss", "false")
        .load())

tx = (brut.select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
          .select("d.*")
          .filter(col("tx_id").isNotNull()
                  & col("carte_id").isNotNull()
                  & col("event_time").isNotNull())
          .withColumn("event_time", to_timestamp("event_time"))
          .withWatermark("event_time", "10 seconds"))

# Cassandra : 20 dernières transactions par carte
cluster_cql = Cluster([CASSANDRA_HOTE], port=9042)
session_cql = cluster_cql.connect("paytanja")
insertion = session_cql.prepare("""
    INSERT INTO transactions_par_carte
    (carte_id, event_time, tx_id, montant, ville, commercant_id)
    VALUES (?, ?, ?, ?, ?, ?)""")

def ecrire_cassandra(batch_df, batch_id):
    lignes = (batch_df.select("carte_id", "event_time", "tx_id",
                              "montant", "ville", "commercant_id").collect())
    if lignes:
        execute_concurrent_with_args(
            session_cql, insertion,
            [(r.carte_id, r.event_time, r.tx_id, r.montant, r.ville, r.commercant_id)
             for r in lignes])
    print(f"[batch {batch_id}] {len(lignes)} lignes écrites dans Cassandra", flush=True)

requete_cassandra = (tx.writeStream
    .foreachBatch(ecrire_cassandra)
    .option("checkpointLocation", f"{CHECKPOINTS}/cassandra")
    .trigger(processingTime="5 seconds")
    .start())

# Bronze : historique sans doublon
def upsert_bronze(batch_df, batch_id):
    batch_df.dropDuplicates(["tx_id"]).createOrReplaceTempView("nouvelles")
    batch_df.sparkSession.sql("""
        MERGE INTO lake.bronze.transactions t
        USING nouvelles s
        ON t.tx_id = s.tx_id
        WHEN NOT MATCHED THEN INSERT *""")
    print(f"[bronze {batch_id}] micro-batch fusionné", flush=True)

requete_bronze = (tx.writeStream
    .foreachBatch(upsert_bronze)
    .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
    .trigger(processingTime="5 seconds")
    .start())

import os, sys
try:
    spark.streams.awaitAnyTermination()
except Exception as e:
    print(f"[stockage] requête tombée : {str(e)[:300]}", file=sys.stderr, flush=True)
finally:
    for q in spark.streams.active:
        try: q.stop()
        except Exception: pass
    try: cluster_cql.shutdown()       # libère les threads Cassandra
    except Exception: pass
os._exit(1)   # sortie forcée, même si un thread traîne → la boucle relance
