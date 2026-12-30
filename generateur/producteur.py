"""Générateur de transactions PayTanja -> topic Kafka « transactions ».

- 20 transactions par seconde ; les 500 cartes sont parcourues À TOUR DE RÔLE
  (chaque carte paie une fois toutes les 25 s, soit 2,4 paiements par minute) :
  une carte légitime ne dépasse donc jamais 5 paiements par minute.
- Chaque carte a une ville habituelle (config.VILLE_HABITUELLE) : 90 % de ses
  paiements y ont lieu.
- Aucune transaction n'est datée dans le futur : event_time est l'heure réelle
  d'émission. Les 7 paiements d'une rafale sont ÉMIS à une seconde d'intervalle.
- 2 % de fraudes, réparties en 3 scénarios (montant, rafale, commerçant à risque).
  Les champs fraude_injectee et scenario servent UNIQUEMENT à l'évaluation.
"""
import itertools
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from config import BOOTSTRAP, CARTES, MONTANT_HABITUEL, VILLE_HABITUELLE, VILLES

TOPIC = "transactions"
DEBIT = 20              # transactions par seconde
PROBA_FRAUDE = 0.02
PROBA_VILLE_HABITUELLE = 0.9

COMMERCANTS = [f"com_{i:03d}" for i in range(100)]
# Bonus « commerçant à risque » : commerçants fictifs qui ne reçoivent que des fraudes.
# La liste de surveillance (data/commercants_surveillance.csv) contient aussi deux
# commerçants ordinaires (com_013, com_042) : leurs paiements légitimes sont des faux positifs.
COMMERCANTS_FRAUDULEUX = ["com_900", "com_901", "com_902"]

tour_de_role = itertools.cycle(CARTES)
en_attente = []          # paiements de rafale à émettre plus tard : (heure d'émission, transaction)


def maintenant():
    return datetime.now(timezone.utc)


def ville_de(carte):
    if random.random() < PROBA_VILLE_HABITUELLE:
        return VILLE_HABITUELLE[carte]
    return random.choice([v for v in VILLES if v != VILLE_HABITUELLE[carte]])


def tx(carte, ville, montant, scenario, commercant=None):
    lat, lon = VILLES[ville]
    return {
        "tx_id": str(uuid.uuid4()),
        "carte_id": carte,
        "montant": round(montant, 2),
        "ville": ville,
        "lat": lat,
        "lon": lon,
        "commercant_id": commercant or random.choice(COMMERCANTS),
        "event_time": maintenant().isoformat(),     # jamais dans le futur
        "fraude_injectee": scenario != "normal",
        "scenario": scenario,
    }


def paiement_normal(carte):
    base = MONTANT_HABITUEL[carte]
    return [tx(carte, ville_de(carte), max(1.0, random.gauss(base, base * 0.2)), "normal")]


def fraude_montant(carte):
    return [tx(carte, ville_de(carte), 15 * MONTANT_HABITUEL[carte], "montant")]


def fraude_rafale(carte):
    # 7 paiements à Rabat en 7 s : le 1er tout de suite, les 6 autres émis 1, 2, ..., 6 s plus tard
    t0 = time.time()
    for i in range(1, 7):
        en_attente.append((t0 + i, carte))
    return [tx(carte, "Rabat", random.uniform(20, 100), "rafale")]


def fraude_commercant(carte):
    return [tx(carte, ville_de(carte), MONTANT_HABITUEL[carte], "commercant",
               commercant=random.choice(COMMERCANTS_FRAUDULEUX))]


FRAUDES = [fraude_montant, fraude_rafale, fraude_commercant]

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


def emettre_rafales_dues():
    global en_attente
    dues = [c for (h, c) in en_attente if h <= time.time()]
    en_attente = [(h, c) for (h, c) in en_attente if h > time.time()]
    for carte in dues:
        envoyer([tx(carte, "Rabat", random.uniform(20, 100), "rafale")])


if __name__ == "__main__":
    print("Générateur démarré (Ctrl+C pour arrêter)")
    try:
        while True:
            debut = time.time()
            for _ in range(DEBIT):
                carte = next(tour_de_role)
                if random.random() < PROBA_FRAUDE:
                    envoyer(random.choice(FRAUDES)(carte))
                else:
                    envoyer(paiement_normal(carte))
            emettre_rafales_dues()
            producteur.flush()
            time.sleep(max(0, 1 - (time.time() - debut)))
    except KeyboardInterrupt:
        producteur.flush()
        print("Arrêt propre.")
