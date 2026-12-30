"""DAG quotidien PayTanja (Airflow 3.3).

Chaque tâche lance un job batch avec --date. Par défaut, la date traitée est
la veille ; on peut forcer une date avec le paramètre 'date' :
    airflow dags trigger paytanja_quotidien -c '{"date": "2026-12-12"}'

Idempotence : chaque job remplace la partition du jour (overwrite) ou fait un
MERGE ; deux exécutions pour la même date donnent le même état final.

Chemins : aucun chemin n'est codé en dur. Le dossier du projet est déduit de
l'emplacement de ce fichier (airflow/dags/ -> racine du projet) ; on peut le
forcer avec la variable d'environnement PAYTANJA_HOME, et l'environnement Python
avec PAYTANJA_VENV (par défaut ~/venv-paytanja).
"""
import os
import shlex
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJET = os.environ.get("PAYTANJA_HOME", str(Path(__file__).resolve().parents[2]))
VENV = os.environ.get("PAYTANJA_VENV", os.path.expanduser("~/venv-paytanja"))
JOUR = "{{ params.date or macros.ds_add(ds, -1) }}"


def commande(script):
    return (f"cd {shlex.quote(PROJET)} && source {shlex.quote(VENV + '/bin/activate')} && "
            f"PYTHONPATH=. python batch/{script}.py --date {JOUR}")


with DAG(
    dag_id="paytanja_quotidien",
    start_date=datetime(2026, 12, 1),
    schedule="30 1 * * *",          # 01:30 chaque nuit
    catchup=False,
    max_active_runs=1,              # jamais deux runs en parallèle sur les mêmes tables
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={"date": Param(None, type=["null", "string"],
                          description="AAAA-MM-JJ ; vide = veille")},
    tags=["paytanja"],
) as dag:
    bronze_to_silver = BashOperator(task_id="bronze_to_silver", bash_command=commande("bronze_to_silver"))
    controle_qualite = BashOperator(task_id="controle_qualite", bash_command=commande("controle_qualite"))
    charger_alertes = BashOperator(task_id="charger_alertes", bash_command=commande("charger_alertes"))
    silver_to_gold = BashOperator(task_id="silver_to_gold", bash_command=commande("silver_to_gold"))
    evaluation = BashOperator(task_id="evaluation", bash_command=commande("evaluation"))

    # Le streaming lit moyenne_carte une seule fois au démarrage : on arrête
    # alertes.py, la boucle de relance le redémarre avec les nouvelles moyennes.
    # [a] empêche pkill de tuer son propre shell (dont la ligne contient le motif).
    recharger_moyennes = BashOperator(
        task_id="recharger_moyennes_streaming",
        bash_command='pkill -f "streaming/[a]lertes.py" || true',
    )

    bronze_to_silver >> controle_qualite >> charger_alertes >> silver_to_gold >> evaluation
    silver_to_gold >> recharger_moyennes
