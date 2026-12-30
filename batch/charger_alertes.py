"""Topic Kafka 'alertes' -> lake.silver.alertes (partitionnée par jour).

Le message d'alerte ne contient que tx_id, regle, score : on le complète par
une jointure avec Silver (carte, ville, montant, date). Seules les alertes
dont la transaction appartient au jour traité sont gardées.

Le sink Kafka de Spark est at-least-once : un redémarrage peut republier une
alerte. dropDuplicates(tx_id, regle) les élimine ici.

Garde-fou : Kafka ne conserve les messages que 7 jours. Rejouer un jour plus ancien
trouverait un topic vide et écraserait des alertes valides par une partition vide.
Si aucune alerte n'est trouvée alors que le jour a des transactions, le job s'arrête
en erreur SANS écrire : silver.alertes reste la source durable des alertes.
"""
import sys

from pyspark.sql.functions import col, from_json, lit

from common.batch import demarrer
from config import BOOTSTRAP

spark, jour = demarrer("charger_alertes")
d = lit(jour)

spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.alertes (
    tx_id STRING, regle STRING, score DOUBLE,
    carte_id STRING, ville STRING, montant DOUBLE,
    event_time TIMESTAMP, jour DATE
) USING iceberg PARTITIONED BY (jour)""")

brut = (spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "alertes")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load())

alertes = (brut
    .select(from_json(col("value").cast("string"),
                      "tx_id STRING, regle STRING, score DOUBLE").alias("a"))
    .select("a.*")
    .filter(col("tx_id").isNotNull() & col("regle").isNotNull())
    .dropDuplicates(["tx_id", "regle"]))

tx_jour = spark.table("lake.silver.transactions").filter(col("jour") == d)

alertes_jour = (alertes.join(tx_jour, "tx_id")
    .select("tx_id", "regle", "score", "carte_id", "ville",
            "montant", "event_time", "jour"))

alertes_jour.cache()
if alertes_jour.count() == 0 and tx_jour.count() > 0:
    print(f"Aucune alerte du {jour} dans le topic (rétention Kafka dépassée ?) : "
          "silver.alertes n'est PAS écrasée.", file=sys.stderr, flush=True)
    spark.stop()
    sys.exit(1)
alertes_jour.writeTo("lake.silver.alertes").overwrite(col("jour") == d)

for r in alertes_jour.groupBy("regle").count().collect():
    print(f"{r['regle']:<16} {r['count']} alertes", flush=True)
spark.stop()
