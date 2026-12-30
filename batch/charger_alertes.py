"""Bronze alertes -> lake.silver.alertes (partitionnée par jour).

Les alertes sont écrites en continu dans lake.bronze.alertes par stockage.py
(MERGE sur tx_id et regle) : elles ne dépendent donc plus de la rétention Kafka.
Ce job garde les alertes dont la transaction appartient au jour traité et les
complète par une jointure avec Silver (carte, ville, montant, date).

Garde-fou : si aucune alerte n'est trouvée alors que le jour a des transactions
(par exemple un jour antérieur à lake.bronze.alertes), le job s'arrête en erreur
SANS écrire, pour ne pas écraser une partition valide par une partition vide.
"""
import sys

from pyspark.sql.functions import col, lit

from common.batch import demarrer

spark, jour = demarrer("charger_alertes")
d = lit(jour)

spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.alertes (
    tx_id STRING, regle STRING, score DOUBLE,
    carte_id STRING, ville STRING, montant DOUBLE,
    event_time TIMESTAMP, jour DATE
) USING iceberg PARTITIONED BY (jour)""")

alertes = (spark.table("lake.bronze.alertes")
    .select("tx_id", "regle", "score")
    .dropDuplicates(["tx_id", "regle"]))

tx_jour = spark.table("lake.silver.transactions").filter(col("jour") == d)

alertes_jour = (alertes.join(tx_jour, "tx_id")
    .select("tx_id", "regle", "score", "carte_id", "ville",
            "montant", "event_time", "jour"))

alertes_jour.cache()
if alertes_jour.count() == 0 and tx_jour.count() > 0:
    print(f"Aucune alerte du {jour} dans lake.bronze.alertes : "
          "silver.alertes n'est PAS écrasée.", file=sys.stderr, flush=True)
    spark.stop()
    sys.exit(1)
alertes_jour.writeTo("lake.silver.alertes").overwrite(col("jour") == d)

for r in alertes_jour.groupBy("regle").count().collect():
    print(f"{r['regle']:<16} {r['count']} alertes", flush=True)
spark.stop()
