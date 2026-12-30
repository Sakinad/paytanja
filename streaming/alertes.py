"""Détection en streaming : règles montant anormal, rafale et commerçant à risque (bonus)
-> topic alertes.

Contrainte : une alerte moins de 5 s après la transaction.
  - montant anormal : jointure flux - table statique, sans état -> mode append ;
  - rafale : agrégation par fenêtre d'1 minute en mode UPDATE : la fenêtre est
    réémise à chaque micro-batch où son compteur change, donc l'alerte part dès
    le 6e paiement au lieu d'attendre la fermeture de la fenêtre (+ watermark).
Chaque alerte porte detecte_a (heure du micro-batch) pour mesurer la latence
(batch/mesure_latence.py).
"""
import os
import sys
import time

from pyspark.sql.functions import (broadcast, col, collect_list, count, current_timestamp, explode,
                                   from_json, lit, struct, to_timestamp, window)

from common.spark import session
from config import BOOTSTRAP, CHECKPOINTS

# Pas de fraude_injectee ici : les règles ne doivent jamais la lire
SCHEMA = """tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
            lat DOUBLE, lon DOUBLE, commercant_id STRING, event_time STRING"""

spark = session("paytanja_alertes")
spark.sparkContext.setLogLevel("WARN")

brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 2000)
        .option("failOnDataLoss", "false")
        .load())

tx = (brut.select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
          .select("d.*")
          .filter(col("tx_id").isNotNull() & col("carte_id").isNotNull()
                  & col("event_time").isNotNull())
          .withColumn("event_time", to_timestamp("event_time"))
          .withWatermark("event_time", "10 seconds"))

# Règle 1 : montant anormal. La table est lue au démarrage ; le DAG arrête ce
# processus après le calcul de Gold et la boucle de relance le redémarre.
moyennes = spark.read.table("lake.gold.moyenne_carte").select("carte_id", "montant_moyen")
alertes_montant = (tx.join(moyennes, "carte_id", "inner")
    .filter(col("montant") > 10 * col("montant_moyen"))
    .select("tx_id", "carte_id", "ville", "event_time",
            lit("montant_anormal").alias("regle"), lit(1.0).alias("score")))

# Règle 2 : rafale (plus de 5 paiements d'une carte dans une fenêtre d'une minute)
rafale = (tx.groupBy(window("event_time", "1 minute"), "carte_id")
    .agg(count("*").alias("n"),
         collect_list(struct("tx_id", "ville", "event_time")).alias("txs"))
    .filter(col("n") > 5)
    .select("carte_id", explode("txs").alias("t"))
    .select(col("t.tx_id").alias("tx_id"), "carte_id", col("t.ville").alias("ville"),
            col("t.event_time").alias("event_time"),
            lit("rafale").alias("regle"), lit(1.0).alias("score")))

# Règle 3 (bonus) : commerçant d'une liste de surveillance. Jointure flux - table statique
# avec un petit fichier CSV, diffusé à tous les exécuteurs (broadcast) ; sans état -> append.
surveillance = broadcast(spark.read.option("header", True)
                         .csv(os.path.abspath("data/commercants_surveillance.csv")).select("commercant_id"))
alertes_commercant = (tx.join(surveillance, "commercant_id", "inner")
    .select("tx_id", "carte_id", "ville", "event_time",
            lit("commercant_risque").alias("regle"), lit(1.0).alias("score")))


def publier(df, nom, mode):
    return (df.withColumn("detecte_a", current_timestamp())
        .selectExpr("tx_id AS key",
                    "to_json(struct(tx_id, carte_id, ville, regle, score, event_time, detecte_a)) AS value")
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("topic", "alertes")
        .option("checkpointLocation", f"{CHECKPOINTS}/{nom}")
        .outputMode(mode)
        .trigger(processingTime="1 second")
        .start())


# Le connecteur Kafka de Spark 4.1.0 fait tomber les requêtes (NullPointerException dans
# KafkaMicroBatchStream$.metrics), surtout au 1er micro-batch après une reprise.
# Relancer tout le processus coûte ~40 s (démarrage de Spark) : les transactions arrivées
# pendant ce temps sont alertées en retard. On relance donc la requête tombée DANS la même
# session (~1-2 s) ; le checkpoint garantit la reprise sans perte.
REQUETES = {"alertes_montant": (alertes_montant, "append"),
            "alertes_rafale": (rafale, "update"),
            "alertes_commercant": (alertes_commercant, "append")}
actives = {nom: publier(df, nom, mode) for nom, (df, mode) in REQUETES.items()}

try:
    while True:
        time.sleep(1)
        for nom, q in list(actives.items()):
            if q.isActive:
                continue
            print(f"[alertes] {nom} tombee : {str(q.exception())[:200]} -> relance",
                  file=sys.stderr, flush=True)
            df, mode = REQUETES[nom]
            try:
                actives[nom] = publier(df, nom, mode)
            except Exception as e:  # par ex. Kafka indisponible : on réessaie à la boucle suivante
                print(f"[alertes] relance de {nom} impossible : {str(e)[:200]}",
                      file=sys.stderr, flush=True)
except Exception as e:
    print(f"[alertes] arret : {str(e)[:300]}", file=sys.stderr, flush=True)
finally:
    for q in spark.streams.active:
        try:
            q.stop()
        except Exception:
            pass
os._exit(1)   # erreur fatale : scripts/lancer_streaming.sh relance le processus
