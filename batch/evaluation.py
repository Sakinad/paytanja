"""Précision / rappel par règle pour un jour.

C'est le SEUL fichier du projet qui lit fraude_injectee (vérité terrain),
dans Silver (requête Spark sur Silver, comme demandé).

  précision = VP / (VP + FP)  : parmi les alertes, part de vraies fraudes
  rappel    = VP / (VP + FN)  : parmi les fraudes, part détectée

Attention : fraude_injectee ne dit pas QUEL scénario a été injecté. Le rappel
d'une règle seule est donc calculé sur toutes les fraudes (montant + rafale) ;
la ligne 'toutes' donne le rappel du système complet.
"""
from pyspark.sql.functions import coalesce, col, lit, to_date, when
from pyspark.sql.functions import sum as fsum

from common.batch import demarrer

spark, jour = demarrer("evaluation")
d = lit(jour)

verite = (spark.table("lake.silver.transactions")
    .filter(col("jour") == d)
    .dropDuplicates(["tx_id"])
    .select("tx_id", coalesce(col("fraude_injectee"), lit(False)).alias("fraude")))
verite.cache()

alertes = (spark.table("lake.silver.alertes")
    .filter(col("jour") == d).select("tx_id", "regle").distinct())

lignes = []
for regle in ["montant_anormal", "rafale", "commercant_risque", "toutes"]:
    choisies = alertes if regle == "toutes" else alertes.filter(col("regle") == regle)
    alertees = choisies.select("tx_id").distinct().withColumn("alerte", lit(True))
    j = (verite.join(alertees, "tx_id", "left")
         .withColumn("alerte", coalesce(col("alerte"), lit(False))))
    r = j.agg(
        fsum(when(col("alerte") & col("fraude"), 1).otherwise(0)).alias("vp"),
        fsum(when(col("alerte") & ~col("fraude"), 1).otherwise(0)).alias("fp"),
        fsum(when(~col("alerte") & col("fraude"), 1).otherwise(0)).alias("fn"),
    ).first()
    vp, fp, fn = r.vp or 0, r.fp or 0, r.fn or 0
    precision = round(vp / (vp + fp), 4) if vp + fp else None
    rappel = round(vp / (vp + fn), 4) if vp + fn else None
    lignes.append((jour, regle, vp, fp, fn, precision, rappel))

schema = ("jour DATE, regle STRING, vp BIGINT, fp BIGINT, fn BIGINT, "
          "precision DOUBLE, rappel DOUBLE")
spark.sql(f"CREATE TABLE IF NOT EXISTS lake.gold.evaluation_jour ({schema}) "
          "USING iceberg PARTITIONED BY (jour)")
resultat = spark.createDataFrame(lignes, schema)
resultat.writeTo("lake.gold.evaluation_jour").overwrite(col("jour") == d)
resultat.show(truncate=False)
spark.stop()
