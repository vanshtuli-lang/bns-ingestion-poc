"""Builds one Airflow DAG per *.dag.yaml file found under dags/."""

from blueprint import build_all_airflow_dags

build_all_airflow_dags()
