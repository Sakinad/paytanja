"""Silver -> Gold pour un jour :
  - gold.kpis_ville_jour    : volume, montants et taux d'alerte par ville
  - gold.alertes_regle_jour : nombre d'alertes par règle
  - gold.moyenne_carte      : moyenne par carte recalculée (MERGE)

moyenne_carte : calculée sur les 30 jours <= date, SANS les transactions
déjà signalées 'montant_anormal' (sinon une fraude x15 gonfle la moyenne et
masque la fraude suivante). Elle sert à la détection des jours SUIVANTS :
la moyenne utilisée le jour J ne contient jamais de données du jour J.
"""
from pyspark.sql.functions import avg, coalesce, col, count, countDistinct, date_sub, lit
from pyspark.sql.functions import round as fround
from pyspark.sql.functions import sum as fsum

from common.batch import demarrer

FENETRE_JOURS = 30

spark, jour = demarrer("silver_to_gold")
d = lit(jour)

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.gold.kpis_ville_jour (
    jour DATE, ville STRING, nb_transactions BIGINT, montant_total DOUBLE,
    montant_moyen DOUBLE, nb_tx_alertees BIGINT, taux_alerte DOUBLE
) USING iceberg PARTITIONED BY (jour)""")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.gold.alertes_regle_jour (
    jour DATE, regle STRING, nb_alertes BIGINT, nb_cartes BIGINT
) USING iceberg PARTITIONED BY (jour)""")

tx = spark.table("lake.silver.transactions").filter(col("jour") == d)
al = spark.table("lake.silver.alertes").filter(col("jour") == d)

# 1. KPIs par ville (une transaction avec 2 alertes ne compte qu'une fois)
tx_alertees = al.select("tx_id").distinct().withColumn("alertee", lit(1))
kpis = (tx.join(tx_alertees, "tx_id", "left")
    .groupBy("jour", "ville")
    .agg(count("*").alias("nb_transactions"),
         fround(fsum("montant"), 2).alias("montant_total"),
         fround(avg("montant"), 2).alias("montant_moyen"),
         fsum(coalesce(col("alertee"), lit(0))).cast("bigint").alias("nb_tx_alertees"))
    .withColumn("taux_alerte", fround(col("nb_tx_alertees") / col("nb_transactions"), 4)))
kpis.writeTo("lake.gold.kpis_ville_jour").overwrite(col("jour") == d)

# 2. Alertes par règle
par_regle = (al.groupBy("jour", "regle")
    .agg(count("*").alias("nb_alertes"), countDistinct("carte_id").alias("nb_cartes")))
par_regle.writeTo("lake.gold.alertes_regle_jour").overwrite(col("jour") == d)

# 3. Moyenne par carte (MERGE : les cartes sans historique gardent leur valeur initiale)
historique = (spark.table("lake.silver.transactions")
    .filter((col("jour") <= d) & (col("jour") > date_sub(d, FENETRE_JOURS))))
suspectes = (spark.table("lake.silver.alertes")
    .filter(col("regle") == "montant_anormal").select("tx_id"))
lignes_moy = (historique.join(suspectes, "tx_id", "left_anti")
    .groupBy("carte_id")
    .agg(fround(avg("montant"), 2).alias("montant_moyen"))
    .collect())
# Matérialisation : le MERGE Iceberg de Spark 4.1 refuse une source lisant une table Iceberg
spark.createDataFrame(lignes_moy, "carte_id STRING, montant_moyen DOUBLE") \
    .createOrReplaceTempView("nouvelles_moyennes")

spark.sql("""
    MERGE INTO lake.gold.moyenne_carte t
    USING nouvelles_moyennes s
    ON t.carte_id = s.carte_id
    WHEN MATCHED THEN UPDATE SET t.montant_moyen = s.montant_moyen
    WHEN NOT MATCHED THEN INSERT (carte_id, montant_moyen) VALUES (s.carte_id, s.montant_moyen)
""")

spark.table("lake.gold.kpis_ville_jour").filter(col("jour") == d).orderBy("ville").show()
spark.table("lake.gold.alertes_regle_jour").filter(col("jour") == d).show()
spark.stop()
