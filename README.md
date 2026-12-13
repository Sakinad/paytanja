# PayTanja : détection de fraude en temps réel

Mini-projet du module **Big Data & Clusters Distribués** (Pr. Hassan Zili), Master Sécurité IT & Big Data, FST Tanger, Université Abdelmalek Essaâdi, 2026–2027.

Binôme : Sakina Daoudi, [Nom du binôme]

PayTanja est une application de paiement fictive. Le projet détecte les paiements suspects au moment où ils se produisent, conserve un historique fiable pour l'audit et produit chaque nuit des indicateurs pour le service des risques. Toutes les données sont générées.

## Architecture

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
generateur/producteur.py      générateur : 20 tx/s, 500 cartes, 6 villes, 2 % de fraudes
streaming/alertes.py          règles montant anormal et rafale -> topic alertes
streaming/stockage.py         écriture Cassandra + Iceberg Bronze (MERGE sur tx_id)
batch/                        bronze_to_silver, controle_qualite, charger_alertes,
                              silver_to_gold, evaluation, init_moyenne
airflow/dags/paytanja_quotidien.py   DAG quotidien
cassandra/schema.cql          keyspace et table transactions_par_carte
common/spark.py, common/batch.py     session Spark et outils batch
scripts/lancer_streaming.sh   relance automatique des jobs streaming
config.py                     paramètres (Kafka, Cassandra, chemins, cartes)
docs/preuves/                 sorties réelles des jobs batch
docs/Rapport_PayTanja.pdf     rapport
```

## Installation

Prérequis : Windows avec WSL2 (Ubuntu), Docker Desktop avec intégration WSL, Python 3.12, Java 17. Machine testée : 8 Go de RAM (arrêter les autres conteneurs).

```bash
# 1. Environnement du projet
python3 -m venv ~/venv-paytanja
source ~/venv-paytanja/bin/activate
pip install "pyspark>=4.1,<4.2" confluent-kafka cassandra-driver pyarrow pandas
mkdir -p ~/paytanja-data/{warehouse,checkpoints}

# 2. Infrastructure
make up          # attendre que cassandra-1 soit (healthy)
make topics
make schema
make init        # crée lake.gold.moyenne_carte

# 3. Airflow (environnement séparé : dépendances incompatibles avec PySpark)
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
- **Règle rafale** : fenêtre fixe d'une minute par carte, alerte si plus de 5 transactions.
- **`fraude_injectee`** n'est jamais lue par les règles ; seule `batch/evaluation.py` la lit, dans Bronze.
- **Cassandra** : `PRIMARY KEY ((carte_id), event_time, tx_id)` avec `CLUSTERING ORDER BY (event_time DESC)`. Les 20 dernières transactions d'une carte sont lues dans une seule partition, déjà triée. Cohérence : R + W > RF. Ici RF = 1 (un nœud, niveau ONE) ; en production RF = 3 avec QUORUM en lecture et en écriture.
- **Sans perte ni doublon** : le checkpoint Spark reprend au bon offset Kafka après un arrêt ; le `MERGE INTO ... WHEN NOT MATCHED` sur `tx_id` ignore les lignes d'un micro-batch rejoué.
- **Mise à jour de la moyenne** : Spark lit la table statique au démarrage ; le DAG arrête `alertes.py` après le calcul de Gold, et la boucle de relance le redémarre avec les nouvelles moyennes.
- **DAG idempotent** : chaque job remplace atomiquement la partition du jour (`writeTo(...).overwrite(jour = date)`) ou fait un `MERGE`. Le DAG traite la veille (J-1). Un contrôle qualité en échec arrête le DAG.

## Résultats (12 décembre 2026)

- Test de redémarrage (`kill -9` sur `stockage.py`) : 157 650 → 160 006 lignes dans Bronze, toujours égal au nombre de `tx_id` distincts.
- DAG exécuté trois fois pour le même jour : comptages Silver et Gold identiques.

| Règle | Précision | Rappel |
|---|---|---|
| montant_anormal | 1,00 | 0,13 |
| rafale | 0,39 | 0,86 |
| les deux | 0,42 | 0,97 |

## Ce qui ne marche pas, et pourquoi

- **Bug du connecteur Kafka de Spark 4.1.0** (`NullPointerException` dans `KafkaMicroBatchStream$.metrics`, SPARK-57438) : les requêtes streaming s'arrêtent régulièrement. Contournement : deux processus séparés relancés automatiquement par `scripts/lancer_streaming.sh` ; les checkpoints et le MERGE rendent ces arrêts sans effet sur les données.
- **MERGE Iceberg dans Spark 4.1** : refuse une source lue depuis une table Iceberg (`No plan for TableReference`). Contourné en matérialisant les moyennes avant le MERGE.
- **Sur-détection de la règle rafale** : 497 cartes sur 500 déclenchent la règle ; une carte fait en moyenne 2,4 paiements par minute, donc dépasser 5 arrive souvent par hasard.
- **Fenêtres fixes** : latence jusqu'à environ 70 s ; une rafale à cheval sur deux minutes n'est pas détectée.
- **`collect()` dans l'écriture Cassandra** : adapté à 20 tx/s, pas à grande échelle.
- **Topic `alertes` en at-least-once** : des doublons sont possibles après une relance ; ils sont éliminés dans `charger_alertes.py` et `evaluation.py`.
- **Mémoire** : sur 8 Go, un conteneur de trop a provoqué l'arrêt de Cassandra (code 137).

## Usage de l'IA

Voir la section 12 du rapport.
