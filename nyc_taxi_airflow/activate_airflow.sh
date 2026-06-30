#!/usr/bin/env bash
# Source this file to activate the environment in any new terminal:
#   source activate_airflow.sh
export AIRFLOW_HOME="/mnt/c/Users/handytec-work/Documents/Challenge3/nyc_taxi_airflow/nyc_taxi_airflow/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="/mnt/c/Users/handytec-work/Documents/Challenge3/nyc_taxi_airflow/nyc_taxi_airflow/dags"
# Make the modules importable by Airflow workers
export PYTHONPATH="/mnt/c/Users/handytec-work/Documents/Challenge3/nyc_taxi_airflow/nyc_taxi_airflow/modules:$PYTHONPATH"
source "/mnt/c/Users/handytec-work/Documents/Challenge3/nyc_taxi_airflow/nyc_taxi_airflow/.venv/bin/activate"
echo "✅  Airflow environment active. AIRFLOW_HOME=/mnt/c/Users/handytec-work/Documents/Challenge3/nyc_taxi_airflow/nyc_taxi_airflow/airflow_home"
