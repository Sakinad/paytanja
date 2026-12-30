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

def demarrer_cassandra():
    return (tx.writeStream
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

def demarrer_bronze():
    return (tx.writeStream
        .foreachBatch(upsert_bronze)
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
        .trigger(processingTime="5 seconds")
        .start())

# Bronze alertes : historique durable des alertes, indépendant de la rétention Kafka (7 jours).
# Le topic est en at-least-once (et la règle rafale en mode update republie des alertes) :
# le MERGE sur (tx_id, regle) n'insère chaque alerte qu'une seule fois, même après un rejeu.
SCHEMA_ALERTE = """tx_id STRING, carte_id STRING, ville STRING, regle STRING, score DOUBLE,
                   event_time TIMESTAMP, detecte_a TIMESTAMP"""
spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.alertes (
    tx_id STRING, carte_id STRING, ville STRING, regle STRING, score DOUBLE,
    event_time TIMESTAMP, detecte_a TIMESTAMP
) USING iceberg PARTITIONED BY (days(detecte_a))""")

alertes_brutes = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", "alertes")
    .option("startingOffsets", "earliest")       # 1er démarrage : reprend ce que Kafka garde encore
    .option("maxOffsetsPerTrigger", 5000)
    .option("failOnDataLoss", "false")
    .load()
    .select(from_json(col("value").cast("string"), SCHEMA_ALERTE).alias("a"))
    .select("a.*")
    .filter(col("tx_id").isNotNull() & col("regle").isNotNull()))

def upsert_bronze_alertes(batch_df, batch_id):
    batch_df.dropDuplicates(["tx_id", "regle"]).createOrReplaceTempView("nouvelles_alertes")
    batch_df.sparkSession.sql("""
        MERGE INTO lake.bronze.alertes t
        USING nouvelles_alertes s
        ON t.tx_id = s.tx_id AND t.regle = s.regle
        WHEN NOT MATCHED THEN INSERT *""")
    print(f"[bronze_alertes {batch_id}] micro-batch fusionné", flush=True)

def demarrer_bronze_alertes():
    return (alertes_brutes.writeStream
        .foreachBatch(upsert_bronze_alertes)
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_alertes")
        .trigger(processingTime="5 seconds")
        .start())

# Le connecteur Kafka de Spark 4.1.0 fait tomber les requêtes (NullPointerException dans
# KafkaMicroBatchStream$.metrics). Relancer tout le processus coûte ~40 s et, avec trois
# requêtes, il tombait presque en continu. On relance donc la requête tombée DANS la même
# session (1 à 2 s) ; le checkpoint garantit la reprise sans perte ni doublon.
import os
import sys
import time

REQUETES = {"cassandra": demarrer_cassandra, "bronze": demarrer_bronze,
            "bronze_alertes": demarrer_bronze_alertes}
actives = {nom: demarrer() for nom, demarrer in REQUETES.items()}

try:
    while True:
        time.sleep(1)
        for nom, q in list(actives.items()):
            if q.isActive:
                continue
            print(f"[stockage] {nom} tombee : {str(q.exception())[:200]} -> relance",
                  file=sys.stderr, flush=True)
            try:
                actives[nom] = REQUETES[nom]()
            except Exception as e:   # par ex. Kafka indisponible : on réessaie à la boucle suivante
                print(f"[stockage] relance de {nom} impossible : {str(e)[:200]}",
                      file=sys.stderr, flush=True)
except Exception as e:
    print(f"[stockage] arret : {str(e)[:300]}", file=sys.stderr, flush=True)
finally:
    for q in spark.streams.active:
        try:
            q.stop()
        except Exception:
            pass
    try:
        cluster_cql.shutdown()       # libère les threads Cassandra
    except Exception:
        pass
os._exit(1)   # erreur fatale : scripts/lancer_streaming.sh relance le processus
