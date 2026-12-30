import json, random, time, uuid
from datetime import datetime, timedelta, timezone
from confluent_kafka import Producer
from config import BOOTSTRAP, CARTES, MONTANT_HABITUEL

TOPIC = "transactions"
DEBIT = 20          # transactions par seconde
PROBA_FRAUDE = 0.02

VILLES = {  # coordonnées approximatives
    "Casablanca": (33.5731, -7.5898), "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811), "Tanger": (35.7595, -5.8340),
    "Fes": (34.0181, -5.0078), "Agadir": (30.4278, -9.5981),
}
COMMERCANTS = [f"com_{i:03d}" for i in range(100)]
# Bonus « commerçant à risque » : commerçants fictifs qui ne reçoivent que des fraudes.
# La liste de surveillance (data/commercants_surveillance.csv) contient aussi deux commerçants
# ordinaires (com_013, com_042) : leurs paiements légitimes produiront des faux positifs.
COMMERCANTS_FRAUDULEUX = ["com_900", "com_901", "com_902"]

def maintenant():
    return datetime.now(timezone.utc)

def tx(carte, ville, montant, t, fraude=False, commercant=None):
    lat, lon = VILLES[ville]
    return {
        "tx_id": str(uuid.uuid4()),
        "carte_id": carte,
        "montant": round(montant, 2),
        "ville": ville,
        "lat": lat,
        "lon": lon,
        "commercant_id": commercant or random.choice(COMMERCANTS),
        "event_time": t.isoformat(),
        "fraude_injectee": fraude,
    }

def paiement_normal():
    carte = random.choice(CARTES)
    base = MONTANT_HABITUEL[carte]
    montant = max(1.0, random.gauss(base, base * 0.2))
    return [tx(carte, random.choice(list(VILLES)), montant, maintenant())]

def fraude_montant():
    carte = random.choice(CARTES)
    return [tx(carte, random.choice(list(VILLES)),
               15 * MONTANT_HABITUEL[carte], maintenant(), fraude=True)]

def fraude_rafale():
    carte, t0 = random.choice(CARTES), maintenant()
    return [tx(carte, "Rabat", random.uniform(20, 100),
               t0 + timedelta(seconds=i), fraude=True) for i in range(7)]

def fraude_commercant():  # bonus : paiement chez un commerçant frauduleux
    carte = random.choice(CARTES)
    return [tx(carte, random.choice(list(VILLES)), MONTANT_HABITUEL[carte], maintenant(),
               fraude=True, commercant=random.choice(COMMERCANTS_FRAUDULEUX))]

def fraude_voyage():  # bonus
    carte, t0 = random.choice(CARTES), maintenant()
    return [tx(carte, "Agadir", 50, t0, fraude=True),
            tx(carte, "Tanger", 60, t0 + timedelta(minutes=10), fraude=True)]

FRAUDES = [fraude_montant, fraude_rafale, fraude_commercant]   # fraude_voyage : non traité

producteur = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
})

def livraison(err, msg):
    if err is not None:
        print(f"Échec d'envoi : {err}")

def envoyer(lot):
    for t in lot:
        producteur.produce(TOPIC, key=t["carte_id"].encode(),
                           value=json.dumps(t).encode(), callback=livraison)
    producteur.poll(0)

if __name__ == "__main__":
    print("Générateur démarré (Ctrl+C pour arrêter)")
    try:
        while True:
            debut = time.time()
            for _ in range(DEBIT):
                if random.random() < PROBA_FRAUDE:
                    envoyer(random.choice(FRAUDES)())
                else:
                    envoyer(paiement_normal())
            producteur.flush()
            time.sleep(max(0, 1 - (time.time() - debut)))
    except KeyboardInterrupt:
        producteur.flush()
        print("Arrêt propre.")
