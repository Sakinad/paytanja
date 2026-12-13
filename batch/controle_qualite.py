"""Contrôle qualité de Silver pour un jour.

Écrit le résultat dans lake.silver.controle_qualite et sort avec le code 1
si un contrôle échoue : Airflow marque alors la tâche en échec et
n'exécute pas la suite (on ne calcule pas de KPI sur des données fausses).
"""
import sys

from pyspark.sql.functions import col, count, countDistinct, lit, to_date, when
from pyspark.sql.functions import sum as fsum

from common.batch import demarrer

spark, jour = demarrer("controle_qualite")
d = lit(jour)

silver = spark.table("lake.silver.transactions").filter(col("jour") == d)
bronze_distinctes = (spark.table("lake.bronze.transactions")
                     .filter(to_date("event_time") == d)
                     .select("tx_id").distinct().count())

m = silver.agg(
    count("*").alias("lignes"),
    countDistinct("tx_id").alias("distinctes"),
    fsum(when(col("carte_id").isNull() | col("ville").isNull(), 1).otherwise(0)).alias("nulles"),
    fsum(when(col("montant") <= 0, 1).otherwise(0)).alias("montants_invalides"),
).first()

lignes, distinctes = m.lignes, m.distinctes
nulles, invalides = m.nulles or 0, m.montants_invalides or 0
taux_rejet = (bronze_distinctes - lignes) / bronze_distinctes if bronze_distinctes else 1.0

controles = [
    ("silver_non_vide", lignes > 0, f"{lignes} lignes"),
    ("sans_doublon_tx_id", lignes == distinctes, f"{lignes} lignes / {distinctes} tx_id distincts"),
    ("cles_non_nulles", nulles == 0, f"{nulles} lignes avec carte_id ou ville nulle"),
    ("montants_positifs", invalides == 0, f"{invalides} montants <= 0"),
    ("taux_rejet_inferieur_1pct", taux_rejet <= 0.01,
     f"{bronze_distinctes} tx Bronze, {lignes} Silver, rejet {taux_rejet:.2%}"),
]

spark.sql("""CREATE TABLE IF NOT EXISTS lake.silver.controle_qualite (
    jour DATE, controle STRING, ok BOOLEAN, detail STRING
) USING iceberg PARTITIONED BY (jour)""")
resultat = spark.createDataFrame([(jour, c, ok, det) for c, ok, det in controles],
                                 "jour DATE, controle STRING, ok BOOLEAN, detail STRING")
resultat.writeTo("lake.silver.controle_qualite").overwrite(col("jour") == d)

for c, ok, det in controles:
    print(f"[{'OK ' if ok else 'KO '}] {c:<28} {det}", flush=True)

echecs = [c for c, ok, _ in controles if not ok]
spark.stop()
if echecs:
    print(f"Contrôle qualité en échec : {echecs}", file=sys.stderr)
    sys.exit(1)
