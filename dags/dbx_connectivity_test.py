"""
Databricks connectivity test for the `astro_to_dbx` connection.

Trigger manually. Two checks:

    check_rest_api   Authenticates against the Databricks REST API (host + token/SP).
                     Proves the workspace is reachable from Astro and the credentials work.
    check_sql        Runs `SELECT 1` on a SQL warehouse. Uses the `http_path` param if set,
                     otherwise the `http_path` in the connection's extras. Skipped if neither.
"""

from datetime import datetime

from airflow.sdk import Param, dag, task

DATABRICKS_CONN_ID = "astro_to_dbx"


@dag(
    schedule=None,  # manual trigger only
    start_date=datetime(2026, 12, 1),
    catchup=False,
    params={
        "http_path": Param(
            None,
            type=["null", "string"],  # "null" makes the field optional in the trigger form
            description="Optional SQL warehouse HTTP path (e.g. /sql/1.0/warehouses/<id>). "
            "Leave empty to use the connection's extras.",
        ),
    },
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

    @task
    def check_sql(params: dict):
        from airflow.exceptions import AirflowSkipException
        from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
        from airflow.sdk import Connection

        http_path = params["http_path"] or None
        extras = Connection.get(DATABRICKS_CONN_ID).extra_dejson
        if not http_path and not (extras.get("http_path") or extras.get("sql_endpoint_name")):
            raise AirflowSkipException(
                "No SQL warehouse configured: set the http_path param or add http_path to the connection extras."
            )

        hook = DatabricksSqlHook(databricks_conn_id=DATABRICKS_CONN_ID, http_path=http_path)
        result = hook.get_first("SELECT 1 AS ok, current_user() AS user, current_catalog() AS catalog")
        print(f"SQL check result: ok={result[0]}, user={result[1]}, catalog={result[2]}")
        if result[0] != 1:
            raise RuntimeError(f"Unexpected SQL result: {result}")

    check_rest_api() >> check_sql()


dbx_connectivity_test()
