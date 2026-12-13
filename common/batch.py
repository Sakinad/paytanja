"""Outils communs aux jobs batch quotidiens : un job = une date = une partition."""
import argparse
from datetime import date

from common.spark import session

FUSEAU = "Africa/Casablanca"


def demarrer(nom):
    """Lit --date AAAA-MM-JJ, ouvre la session Spark et fixe le fuseau.

    Tous les jobs utilisent le même fuseau : date(event_time) donne donc
    le même jour partout (Silver, Gold, évaluation).
    """
    parser = argparse.ArgumentParser(description=nom)
    parser.add_argument("--date", required=True, help="jour traité, AAAA-MM-JJ")
    jour = date.fromisoformat(parser.parse_args().date)  # refuse un format invalide

    spark = session(nom)
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", FUSEAU)
    print(f"=== {nom} pour le {jour} ===", flush=True)
    return spark, jour
