"""Mesure de la latence de détection (objectif de l'énoncé : < 5 s).

latence = detecte_a (heure du micro-batch qui publie l'alerte) - event_time (heure du paiement).
Rafale : mesurée par rapport au DERNIER paiement de la carte au moment de l'alerte,
celui qui fait dépasser le seuil ; les 5 premiers ne pouvaient pas être détectés avant.
Usage : PYTHONPATH=. python batch/mesure_latence.py [--minutes N]  (N : dernières minutes seulement)
"""
import argparse

from pyspark.sql.functions import col, count, expr, from_json
from pyspark.sql.functions import max as fmax
from pyspark.sql.functions import min as fmin

from common.spark import session
from config import BOOTSTRAP

parser = argparse.ArgumentParser()
parser.add_argument("--minutes", type=int, default=0, help="0 = toutes les alertes")
MINUTES = parser.parse_args().minutes

spark = session("mesure_latence")
spark.sparkContext.setLogLevel("ERROR")

alertes = (spark.read.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", "alertes")
    .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
    .select(from_json(col("value").cast("string"),
            "tx_id STRING, carte_id STRING, regle STRING, "
            "event_time TIMESTAMP, detecte_a TIMESTAMP").alias("a"))
    .select("a.*")
    .filter(col("detecte_a").isNotNull()))   # les anciennes alertes n'ont pas detecte_a
if MINUTES:
    alertes = alertes.filter(expr(f"detecte_a >= current_timestamp() - INTERVAL {MINUTES} MINUTES"))

def par_transaction(regle):
    return (alertes.filter(col("regle") == regle)
            .groupBy("tx_id").agg(fmin("detecte_a").alias("d"), fmin("event_time").alias("e")))


montant = par_transaction("montant_anormal")
commercant = par_transaction("commercant_risque")
rafale = (alertes.filter(col("regle") == "rafale")
    .groupBy("carte_id", "detecte_a").agg(fmax("event_time").alias("e"))
    .withColumnRenamed("detecte_a", "d"))

for nom, df in [("montant_anormal", montant), ("rafale", rafale), ("commercant_risque", commercant)]:
    lat = df.withColumn("s", expr("(unix_micros(d) - unix_micros(e)) / 1e6"))
    (lat.agg(count("*").alias("alertes"),
             expr("round(avg(s), 2)").alias("moyenne_s"),
             expr("round(percentile_approx(s, 0.5), 2)").alias("mediane_s"),
             expr("round(percentile_approx(s, 0.95), 2)").alias("p95_s"),
             expr("round(max(s), 2)").alias("max_s"),
             expr("round(100 * avg(CASE WHEN s <= 5 THEN 1 ELSE 0 END), 1)").alias("pct_sous_5s"))
        .withColumn("regle", expr(f"'{nom}'"))
        .select("regle", "alertes", "moyenne_s", "mediane_s", "p95_s", "max_s", "pct_sous_5s")
        .show(truncate=False))
spark.stop()
