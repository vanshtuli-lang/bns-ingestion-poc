"""Every *.dag.yaml must build into a valid DAG."""

from airflow.models import DagBag


def test_dags_load_without_errors():
    dag_bag = DagBag(dag_folder="dags", include_examples=False)
    assert not dag_bag.import_errors, dag_bag.import_errors
    assert {
        "bns_transactions_ingest",
        "bns_customers_ingest",
        "bns_reference_data_ingest",
    } <= set(dag_bag.dag_ids)
