"""Précision et rappel de chaque règle pour un jour (requête Spark sur Silver).

C'est le SEUL fichier du projet qui lit la vérité terrain (fraude_injectee, scenario).
Les règles ne la voient jamais : elles lisent Kafka, et leur schéma ne contient pas ces champs.

Pour chaque règle :
  précision        = alertes sur une vraie fraude / toutes les alertes de la règle
  rappel du scénario = fraudes DU SCÉNARIO VISÉ ayant déclenché la règle / fraudes de ce scénario
                       (montant_anormal -> montant, rafale -> rafale, commercant_risque -> commercant)
  rappel global    = fraudes de tous scénarios détectées par la règle / toutes les fraudes
La ligne « toutes » combine les trois règles (une transaction est alertée si au moins une
règle l'a signalée). Les jours générés avant l'ajout du champ scenario n'ont pas de rappel
par scénario (NULL).
"""
from pyspark.sql.functions import coalesce, col, count, lit, when
from pyspark.sql.functions import sum as fsum

from common.batch import demarrer

SCENARIO_VISE = {"montant_anormal": "montant", "rafale": "rafale",
                 "commercant_risque": "commercant", "toutes": None}

spark, jour = demarrer("evaluation")
d = lit(jour)

verite = (spark.table("lake.silver.transactions")
    .filter(col("jour") == d)
    .dropDuplicates(["tx_id"])
    .select("tx_id",
            coalesce(col("fraude_injectee"), lit(False)).alias("fraude"),
            col("scenario")))
verite.cache()

alertes = (spark.table("lake.silver.alertes")
    .filter(col("jour") == d).select("tx_id", "regle").distinct())

lignes = []
for regle, scenario in SCENARIO_VISE.items():
    choisies = alertes if regle == "toutes" else alertes.filter(col("regle") == regle)
    alertees = choisies.select("tx_id").distinct().withColumn("alerte", lit(True))
    j = (verite.join(alertees, "tx_id", "left")
         .withColumn("alerte", coalesce(col("alerte"), lit(False))))
    vise = col("fraude") if scenario is None else (col("scenario") == scenario)
    r = j.agg(
        fsum(when(col("alerte"), 1).otherwise(0)).alias("alertes"),
        fsum(when(col("alerte") & col("fraude"), 1).otherwise(0)).alias("vp"),
        fsum(when(col("alerte") & ~col("fraude"), 1).otherwise(0)).alias("fp"),
        fsum(when(col("fraude"), 1).otherwise(0)).alias("fraudes"),
        fsum(when(vise, 1).otherwise(0)).alias("fraudes_scenario"),
        fsum(when(vise & col("alerte"), 1).otherwise(0)).alias("detectees_scenario"),
        count(col("scenario")).alias("avec_scenario"),
    ).first()
    vp, fp = r.vp or 0, r.fp or 0
    fraudes = r.fraudes or 0
    precision = round(vp / (vp + fp), 4) if vp + fp else None
    rappel_global = round(vp / fraudes, 4) if fraudes else None
    if r.avec_scenario and r.fraudes_scenario:
        rappel_scenario = round(r.detectees_scenario / r.fraudes_scenario, 4)
        fs, ds = r.fraudes_scenario, r.detectees_scenario
    else:                      # jour antérieur au champ scenario
        rappel_scenario, fs, ds = None, None, None
    lignes.append((jour, regle, scenario or "tous", r.alertes or 0, vp, fp, precision,
                   fs, ds, rappel_scenario, rappel_global))

schema = ("jour DATE, regle STRING, scenario_vise STRING, alertes BIGINT, vp BIGINT, fp BIGINT, "
          "precision DOUBLE, fraudes_scenario BIGINT, detectees_scenario BIGINT, "
          "rappel_scenario DOUBLE, rappel_global DOUBLE")
# Table dérivée et recalculable : recréée si elle a encore l'ancien schéma
if spark.catalog.tableExists("lake.gold.evaluation_jour") and \
        "rappel_scenario" not in spark.table("lake.gold.evaluation_jour").columns:
    spark.sql("DROP TABLE lake.gold.evaluation_jour")
spark.sql(f"CREATE TABLE IF NOT EXISTS lake.gold.evaluation_jour ({schema}) "
          "USING iceberg PARTITIONED BY (jour)")
resultat = spark.createDataFrame(lignes, schema)
resultat.writeTo("lake.gold.evaluation_jour").overwrite(col("jour") == d)
resultat.drop("jour").show(truncate=False)
spark.stop()
