import os
import random


# Pour le producteur et Spark, qui tournent sur votre machine : ports exposés à l'hôte
BOOTSTRAP = "localhost:9092,localhost:9094,localhost:9095"
CASSANDRA_HOTE = "127.0.0.1"

# Données : hors de /mnt/c pour la vitesse. Remplacez "etudiant" par votre nom Ubuntu.
DONNEES = os.path.expanduser("~/paytanja-data")
WAREHOUSE = f"{DONNEES}/warehouse"
CHECKPOINTS = f"{DONNEES}/checkpoints"

CARTES = [f"carte_{i:04d}" for i in range(500)]
_rng = random.Random(42)   # graine fixe : mêmes montants à chaque lancement
MONTANT_HABITUEL = {c: _rng.uniform(20, 300) for c in CARTES}
