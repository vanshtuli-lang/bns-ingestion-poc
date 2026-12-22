"""
Databricks connectivity test for the `astro_to_dbx` connection.

Trigger manually. Authenticates against the Databricks REST API (host + token/SP),
proving the workspace is reachable from Astro and the credentials work.
"""

from datetime import datetime

from airflow.sdk import dag, task

DATABRICKS_CONN_ID = "astro_to_dbx"


@dag(
    schedule=None,  # manual trigger only
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 0},  # fail fast: this is a diagnostic
    tags=["databricks", "connectivity-test"],
)
def dbx_connectivity_test():

    @task
    def check_rest_api():
        from airflow.providers.databricks.hooks.databricks import DatabricksHook

        hook = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID, retry_limit=1)
        ok, message = hook.test_connection()
        print(f"Host: {hook.host}")
        print(f"REST API test: ok={ok}, message={message}")
        if not ok:
            raise RuntimeError(f"Databricks REST API check failed for '{DATABRICKS_CONN_ID}': {message}")

    check_rest_api()


dbx_connectivity_test()
