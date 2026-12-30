# PayTanja : détection de fraude en temps réel

Mini-projet du module **Big Data & Clusters Distribués** (Pr. Hassan Zili), Master Sécurité IT & Big Data, FST Tanger, Université Abdelmalek Essaâdi, 2026–2027.

Réalisé par : Sakina Daoudi

PayTanja est une application de paiement fictive. Le projet détecte les paiements suspects au moment où ils se produisent, conserve un historique fiable pour l'audit et produit chaque nuit des indicateurs pour le service des risques. Toutes les données sont générées.

## Architecture

![Architecture du pipeline PayTanja](docs/architecture.png)

```mermaid
flowchart LR
    G["Générateur Python"] -->|"paiements, clé = carte_id"| K[("Kafka : transactions")]
    REF[("Iceberg Gold : moyenne_carte")] -.->|"table de référence"| S2
    K --> S1["stockage.py"]
    K --> S2["alertes.py"]
    S2 -->|alertes| KA[("Kafka : alertes")]
    S1 -->|"dernières transactions"| C[("Cassandra")]
    S1 -->|historique| B[("Iceberg Bronze")]
    B --> A["Airflow : DAG quotidien"] --> SV[("Silver")] --> GD[("Gold")]
    KA --> A
```

| Composant | Version |
|---|---|
| Kafka (KRaft, 3 brokers) | 4.4.0 |
| Spark / PySpark | 4.1 |
| spark-sql-kafka | 4.1.0 |
| Iceberg (iceberg-spark-runtime-4.1_2.13) | 1.12.0 |
| Cassandra | 5.0 |
| Airflow | 3.3.2 |
| Python / Java | 3.12 / 17 |

## Structure du dépôt

```
generateur/producteur.py      générateur : 20 tx/s, 500 cartes, 6 villes, 2 % de fraudes (3 scénarios)
streaming/alertes.py          règles montant anormal, rafale et commerçant à risque -> topic alertes
streaming/stockage.py         écriture Cassandra + Iceberg Bronze (MERGE sur tx_id)
batch/                        bronze_to_silver, controle_qualite, charger_alertes,
                              silver_to_gold, evaluation, init_moyenne, mesure_latence
airflow/dags/paytanja_quotidien.py   DAG quotidien
cassandra/schema.cql          keyspace et table transactions_par_carte
common/spark.py, common/batch.py     session Spark et outils batch
scripts/lancer_streaming.sh   relance automatique des jobs streaming
config.py                     paramètres (Kafka, Cassandra, chemins, cartes)
data/commercants_surveillance.csv   liste de surveillance (bonus)
dashboard/app.py              tableau de bord Streamlit (bonus)
docs/preuves/                 sorties réelles des jobs batch
docs/Rapport_PayTanja.pdf     rapport
docs/architecture.png         schéma d'architecture
```

## Installation

Prérequis : Windows avec WSL2 (Ubuntu), Docker Desktop avec intégration WSL, Python 3.12, Java 17. Machine testée : 16 Go de RAM, dont 10 Go alloués à WSL (fichier `%USERPROFILE%\.wslconfig` : `memory=10GB`, `swap=8GB`) ; arrêter les autres conteneurs.

Installation en une commande (environnement Python, Kafka, Cassandra, topics, schéma, table moyenne_carte) :

```bash
make install
```

Airflow s'installe à part, dans un environnement séparé (ses dépendances sont incompatibles avec PySpark) :

```bash
python3 -m venv ~/venv-airflow
source ~/venv-airflow/bin/activate
pip install "apache-airflow==3.3.2" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt"
export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/airflow/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone   # interface sur http://localhost:8080
```

## Lancement

Toutes les commandes se lancent depuis la racine du projet, avec `~/venv-paytanja` activé.

```bash
PYTHONPATH=. python generateur/producteur.py &   # générateur
make streaming                                   # stockage.py + alertes.py
make verif                                       # Bronze : lignes = distinctes
make batch DATE=2026-12-12                       # jobs batch à la main
make latence MIN=5                               # latence des alertes des 5 dernières minutes (objectif < 5 s)
make dashboard                                   # tableau de bord : http://localhost:8501
make stop-streaming
make down
```

Vérifications utiles :

```bash
docker exec cassandra-1 cqlsh -e "SELECT * FROM paytanja.transactions_par_carte WHERE carte_id='carte_0141' LIMIT 20;"
docker exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic alertes --max-messages 10
tail -n 10 logs/relances.log
```

## Choix techniques

- **Clé Kafka `carte_id`** : toutes les transactions d'une carte vont dans la même partition, donc dans l'ordre (nécessaire pour la règle rafale).
- **6 partitions, réplication 3, `acks=all` + idempotence** : parallélisme de lecture dans Spark, et aucune perte si un broker tombe.
- **Temps d'événement et watermark de 10 s** : les règles utilisent l'heure du paiement ; l'état des fenêtres est libéré après 10 s de retard.
- **Règle montant anormal** : jointure flux–table statique avec `lake.gold.moyenne_carte` (montant > 10 × moyenne).
- **Règle rafale** : fenêtre fixe d'une minute par carte, alerte si plus de 5 transactions. Requête en mode `update` : la fenêtre est réémise dès que son compteur change, donc l'alerte part au 6e paiement sans attendre la fin de la minute (objectif de latence < 5 s). Trigger de 1 s.
- **`fraude_injectee`** n'est jamais lue par les règles ; elle est conservée dans Bronze et Silver, et seule `batch/evaluation.py` la lit (requête Spark sur Silver).
- **Cassandra** : `PRIMARY KEY ((carte_id), event_time, tx_id)` avec `CLUSTERING ORDER BY (event_time DESC)`. Les 20 dernières transactions d'une carte sont lues dans une seule partition, déjà triée. Cohérence : R + W > RF. Ici RF = 1 (un nœud, niveau ONE) ; en production RF = 3 avec QUORUM en lecture et en écriture.
- **Sans perte ni doublon** : le checkpoint Spark reprend au bon offset Kafka après un arrêt ; le `MERGE INTO ... WHEN NOT MATCHED` sur `tx_id` ignore les lignes d'un micro-batch rejoué.
- **Mise à jour de la moyenne** : Spark lit la table statique au démarrage ; le DAG arrête `alertes.py` après le calcul de Gold, et la boucle de relance le redémarre avec les nouvelles moyennes.
- **Règle commerçant à risque (bonus)** : jointure du flux avec une liste de surveillance (CSV diffusé en broadcast), sans état, mode `append`.
- **Relance dans la session** : `alertes.py` surveille ses requêtes et relance celle qui tombe (bug du connecteur) sans redémarrer Spark : 1 à 2 s au lieu d'environ 40 s.
- **Gold** : par jour et par ville, nombre de transactions, montant total, nombre d'alertes par règle (`nb_alertes_montant`, `nb_alertes_rafale`, `nb_alertes_commercant`) ; alertes par règle et par jour ; moyenne par carte.
- **DAG idempotent** : chaque job remplace atomiquement la partition du jour (`writeTo(...).overwrite(jour = date)`) ou fait un `MERGE`. Le DAG traite la veille (J-1). Un contrôle qualité en échec arrête le DAG.

## Résultats (12 décembre 2026)

- Test de redémarrage (`kill -9` sur `stockage.py`) : 157 650 → 160 006 lignes dans Bronze, toujours égal au nombre de `tx_id` distincts.
- DAG exécuté trois fois pour le même jour : comptages Silver et Gold identiques.
- Latence des alertes (`make latence MIN=5`, 29 décembre 2026) : médiane 0,58 s et p95 1,01 s pour montant_anormal ; médiane 0,50 s et p95 1,22 s pour rafale ; **100 % des alertes en moins de 5 s**.

| Règle | Précision | Rappel |
|---|---|---|
| montant_anormal | 1,00 | 0,13 |
| rafale | 0,39 | 0,86 |
| les deux | 0,42 | 0,97 |

## Ce qui ne marche pas, et pourquoi

- **Bug du connecteur Kafka de Spark 4.1.0** (`NullPointerException` dans `KafkaMicroBatchStream$.metrics`, SPARK-57438) : les requêtes streaming s'arrêtent régulièrement. Contournement : deux processus séparés relancés automatiquement par `scripts/lancer_streaming.sh` ; les checkpoints et le MERGE rendent ces arrêts sans effet sur les données.
- **MERGE Iceberg dans Spark 4.1** : refuse une source lue depuis une table Iceberg (`No plan for TableReference`). Contourné en matérialisant les moyennes avant le MERGE.
- **Sur-détection de la règle rafale** : 497 cartes sur 500 déclenchent la règle ; une carte fait en moyenne 2,4 paiements par minute, donc dépasser 5 arrive souvent par hasard.
- **Fenêtres fixes** : une rafale à cheval sur deux minutes n'est pas détectée. Le mode `update` republie une fenêtre à chaque nouveau paiement, d'où des alertes rafale en double dans le topic (dédupliquées en aval).
- **Latence et bug du connecteur** : relancer tout le processus après chaque chute prenait environ 40 s (démarrage de Spark) et retardait 17 à 19 % des alertes (p95 de 70 à 80 s). La requête tombée est maintenant relancée dans la même session Spark (1 à 2 s), ce qui ramène le p95 à environ 1 s. En production, quelques centaines de millisecondes demanderaient Flink ou le Real-Time Mode de Spark 4.3.
- **Rétention Kafka (7 jours)** : après une interruption plus longue, des transactions non stockées ont été supprimées par Kafka ; `failOnDataLoss=false` permet de reprendre au plus ancien message disponible. Un rejeu de `charger_alertes.py` sur un jour ancien a trouvé un topic vide et écrasé la partition : elle a été restaurée par le time travel d'Iceberg (`rollback_to_timestamp`), et un garde-fou empêche désormais d'écraser une partition par un résultat vide.
- **`collect()` dans l'écriture Cassandra** : adapté à 20 tx/s, pas à grande échelle.
- **Topic `alertes` en at-least-once** : des doublons sont possibles après une relance ; ils sont éliminés dans `charger_alertes.py` et `evaluation.py`.
- **Mémoire** : avec la configuration WSL par défaut (8 Go), le système a manqué de mémoire (Cassandra puis une session Spark tuées par le noyau). Solution : 10 Go pour WSL et 1 Go de mémoire driver pour chaque job streaming.
- **Liste de surveillance trop large** : la règle commerçant à risque a une précision de 0,30, car la liste contient deux commerçants ordinaires ; il faudrait la combiner avec un autre critère.

## Bonus réalisés

- **Règle « commerçant à risque » (+1)** : jointure du flux avec la liste de surveillance
  `data/commercants_surveillance.csv` (broadcast, mode append). Le générateur injecte un
  3e scénario (paiement chez un commerçant frauduleux). La liste contient aussi 2 commerçants
  ordinaires, d'où des faux positifs volontaires.
- **Tableau de bord temps réel (+1)** : `make dashboard`, puis http://localhost:8501
  (Streamlit, lit le topic `alertes`, rafraîchi toutes les 2 s).

| Règle (30/12/2026) | Précision | Rappel | Latence p95 |
|---|---|---|---|
| montant_anormal | 1,00 | 0,11 | 1,33 s |
| rafale | 0,28 | 0,74 | 1,78 s |
| commercant_risque | 0,30 | 0,14 | 1,18 s |
| les trois | 0,30 | 0,95 | — |

## Déclaration d'usage d'assistants IA

Claude (Anthropic) a été utilisé comme assistant pendant le projet : diagnostic des erreurs (bug du connecteur Kafka de Spark 4.1.0, blocage de `stockage.py`, MERGE Iceberg), écriture des jobs batch, du DAG Airflow, du script de relance, du script de mesure de latence, de la règle bonus et du tableau de bord, du README et du Makefile, et structuration du rapport. Toutes les commandes ont été exécutées sur notre machine et tous les résultats présentés sont des sorties réelles. Le code a été relu, testé et compris ; nous pouvons en justifier chaque choix.
