#!/usr/bin/env bash
# Relance automatique d'un job streaming (contournement du NPE de spark-sql-kafka 4.1.0)
cd "$(dirname "$0")/.." || exit 1
source "$HOME/venv-paytanja/bin/activate"
export PYTHONPATH=.
export PAYTANJA_DRIVER_MEMORY=1g
JOB="$1"
mkdir -p logs
while true; do
  python "streaming/$JOB.py" >> "logs/$JOB.log" 2>&1
  code=$?
  echo "$(date '+%F %T') $JOB tombé (code $code), relance dans 10 s" | tee -a logs/relances.log
  sleep 10
done
