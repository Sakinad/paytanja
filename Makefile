PYTHON  = PYTHONPATH=. $(HOME)/venv-paytanja/bin/python
KAFKA   = docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092
DATE   ?= $(shell date -d yesterday +%F)

.PHONY: help install up topics schema init streaming stop-streaming batch verif latence dashboard down

help:
	@echo "make install         installation complète en une commande"
	@echo "make up              démarre Kafka (3 brokers) et Cassandra"
	@echo "make topics          crée les topics transactions (6 part.) et alertes (3 part.)"
	@echo "make schema          crée le keyspace et la table Cassandra"
	@echo "make init            initialise lake.gold.moyenne_carte"
	@echo "make streaming       lance stockage.py et alertes.py avec relance automatique"
	@echo "make stop-streaming  arrête les jobs streaming"
	@echo "make batch DATE=AAAA-MM-JJ  exécute les 5 jobs batch pour un jour"
	@echo "make dashboard      tableau de bord temps réel (http://localhost:8501)"
	@echo "make verif           compte Bronze (lignes = distinctes)"
	@echo "make down            arrête les conteneurs"

up:
	docker compose --profile kafka up -d
	docker compose --profile cassandra up -d cassandra-1
	@echo "Attendre que cassandra-1 soit (healthy) : docker ps"

topics:
	$(KAFKA) --create --if-not-exists --topic transactions --partitions 6 --replication-factor 3
	$(KAFKA) --create --if-not-exists --topic alertes --partitions 3 --replication-factor 3
	$(KAFKA) --describe --topic transactions

schema:
	docker exec -i cassandra-1 cqlsh < cassandra/schema.cql

init:
	$(PYTHON) batch/init_moyenne.py

streaming:
	nohup scripts/lancer_streaming.sh stockage >/dev/null 2>&1 &
	nohup scripts/lancer_streaming.sh alertes  >/dev/null 2>&1 &
	@echo "Relances visibles dans logs/relances.log"

stop-streaming:
	-pkill -f "[l]ancer_streaming.sh"
	-pkill -f "streaming/[s]tockage.py"
	-pkill -f "streaming/[a]lertes.py"

batch:
	$(PYTHON) batch/bronze_to_silver.py --date $(DATE)
	$(PYTHON) batch/controle_qualite.py --date $(DATE)
	$(PYTHON) batch/charger_alertes.py  --date $(DATE)
	$(PYTHON) batch/silver_to_gold.py   --date $(DATE)
	$(PYTHON) batch/evaluation.py       --date $(DATE)

verif:
	$(PYTHON) -c "from common.spark import session; s=session('verif'); s.sparkContext.setLogLevel('ERROR'); s.sql('SELECT COUNT(*) AS lignes, COUNT(DISTINCT tx_id) AS distinctes FROM lake.bronze.transactions').show()"

down: stop-streaming
	docker compose --profile kafka --profile cassandra down

install:
	python3 -m venv $(HOME)/venv-paytanja
	$(HOME)/venv-paytanja/bin/pip install "pyspark>=4.1,<4.2" confluent-kafka cassandra-driver pyarrow pandas streamlit
	mkdir -p $(HOME)/paytanja-data/warehouse $(HOME)/paytanja-data/checkpoints logs
	chmod +x scripts/lancer_streaming.sh
	$(MAKE) up
	@echo "Attente de Cassandra..."; until docker inspect -f '{{.State.Health.Status}}' cassandra-1 2>/dev/null | grep -q healthy; do sleep 5; done
	$(MAKE) topics schema init
	@echo "Installation terminée. Lancer : make streaming"

latence:
	$(PYTHON) batch/mesure_latence.py $(if $(MIN),--minutes $(MIN))

dashboard:
	PYTHONPATH=. $(HOME)/venv-paytanja/bin/streamlit run dashboard/app.py --server.headless true
