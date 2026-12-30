"""Bronze -> Silver : nettoie et déduplique les transactions d'un jour.

Idempotent : overwrite(jour = date) remplace atomiquement la partition du jour,
donc relancer le job pour la même date donne exactement le même résultat.
"""
from pyspark.sql.functions import col, lit, to_date

from common.batch import demarrer

spark, jour = demarrer("bronze_to_silver")
d = lit(jour)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.transactions (
    tx_id STRING, carte_id STRING, montant DOUBLE, ville STRING,
    lat DOUBLE, lon DOUBLE, commercant_id STRING,
    event_time TIMESTAMP, jour DATE, fraude_injectee BOOLEAN
) USING iceberg PARTITIONED BY (jour)""")
# Ancienne version de la table sans fraude_injectee : on ajoute la colonne
if "fraude_injectee" not in spark.table("lake.silver.transactions").columns:
    spark.sql("ALTER TABLE lake.silver.transactions ADD COLUMN fraude_injectee BOOLEAN")

bronze_jour = (spark.table("lake.bronze.transactions")
               .withColumn("jour", to_date("event_time"))
               .filter(col("jour") == d))

silver = (bronze_jour
    .filter(col("tx_id").isNotNull() & col("carte_id").isNotNull()
            & col("ville").isNotNull() & col("montant").isNotNull()
            & (col("montant") > 0)
            & col("lat").between(-90, 90) & col("lon").between(-180, 180))
    .dropDuplicates(["tx_id"])
    # fraude_injectee gardée pour l'évaluation (sur Silver) ; les règles lisent Kafka, jamais Silver
    .select("tx_id", "carte_id", "montant", "ville", "lat", "lon",
            "commercant_id", "event_time", "jour", "fraude_injectee"))

silver.cache()
n_bronze, n_silver = bronze_jour.count(), silver.count()

silver.writeTo("lake.silver.transactions").overwrite(col("jour") == d)

print(f"Bronze : {n_bronze} lignes -> Silver : {n_silver} lignes "
      f"({n_bronze - n_silver} rejetées ou doublons)", flush=True)
spark.stop()
