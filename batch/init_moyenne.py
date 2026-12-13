from common.spark import session
from config import MONTANT_HABITUEL

spark = session("init_moyenne")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
spark.sql("CREATE TABLE IF NOT EXISTS lake.gold.moyenne_carte "
          "(carte_id STRING, montant_moyen DOUBLE) USING iceberg")
valeurs = list(MONTANT_HABITUEL.items())
spark.createDataFrame(valeurs, "carte_id STRING, montant_moyen DOUBLE") \
     .writeTo("lake.gold.moyenne_carte").createOrReplace()
print(f"{len(valeurs)} cartes écrites")
