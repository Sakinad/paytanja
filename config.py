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

# Villes et ville habituelle de chaque carte (graine séparée : les montants ne changent pas)
VILLES = {  # coordonnées approximatives
    "Casablanca": (33.5731, -7.5898), "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811), "Tanger": (35.7595, -5.8340),
    "Fes": (34.0181, -5.0078), "Agadir": (30.4278, -9.5981),
}
_rng_ville = random.Random(43)
VILLE_HABITUELLE = {c: _rng_ville.choice(sorted(VILLES)) for c in CARTES}
