"""
Databricks Tour: Airflow orchestrating Spark notebooks in Databricks.

Starts automatically when blob_control_file_tour updates the BNS_BRONZE Asset.

    bronze_to_silver     notebook: clean + type the raw data       -> DEFERRED
    silver_to_gold       notebook: business aggregates              -> DURABLE EXECUTION
    refresh_table_stats  Python: per-table work that resumes        -> TASK STATE STORE

With demo_failures on (the default), two tasks fail once on purpose and recover:
    silver_to_gold       crashes right after submitting  -> retry RECONNECTS to the same Databricks run
    refresh_table_stats  crashes after 2 of 4 tables     -> retry RESUMES at table 3

Each Databricks task has a "See Databricks Job Run" button that links to the run.
Notebook code lives in include/databricks/notebooks/.
"""

from datetime import datetime, timedelta

from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.sdk import Asset, Param, dag, task

DATABRICKS_CONN_ID = "databricks_default"
SQL_WAREHOUSE_HTTP_PATH = "/sql/1.0/warehouses/13c248d9d4162df1"
NOTEBOOK_DIR = "/Workspace/Users/vanshtuli17@gmail.com"  # where you imported the notebooks

BNS_BRONZE = Asset("bns_bronze")  # same name as in blob_control_file_tour = same Asset


class DatabricksNotebookLineageOperator(DatabricksSubmitRunOperator):
    """FEATURE (Lineage): tell Observe which tables a notebook reads and writes.

    Airflow only sees "submit a notebook run", not the tables inside it, so we
    declare them. The namespace comes from the same Databricks connection that
    load_bronze_table uses, so these table nodes join onto the bronze tables it
    reports, giving one graph: blob -> bronze -> silver -> gold.
    """

    def __init__(self, *, lineage_inputs=(), lineage_outputs=(), **kwargs):
        super().__init__(**kwargs)
        self.lineage_inputs = list(lineage_inputs)  # e.g. "bronze.customers" (catalog bns_poc)
        self.lineage_outputs = list(lineage_outputs)

    def get_openlineage_facets_on_start(self):
        from openlineage.client.event_v2 import Dataset

        from airflow.providers.openlineage.extractors import OperatorLineage

        namespace = f"databricks://{self._hook.host}"  # same format the SQL operator emits
        return OperatorLineage(
            inputs=[Dataset(namespace=namespace, name=f"bns_poc.{t}") for t in self.lineage_inputs],
            outputs=[Dataset(namespace=namespace, name=f"bns_poc.{t}") for t in self.lineage_outputs],
        )


class CrashAfterSubmitOperator(DatabricksNotebookLineageOperator):
    """DEMO ONLY: on try 1, "crash" right after the Databricks run was submitted.

    The Databricks run keeps going. The retry finds the saved run ID and either
    reconnects to it (still running) or picks up its result (already finished).
    It never submits a second run. A real worker crash follows the same path.
    """

    def poll_until_complete(self, external_id, context):
        if context["params"]["demo_failures"] and context["ti"].try_number == 1:
            raise RuntimeError(f"Simulated worker crash. Databricks run {external_id} is still running.")
        return super().poll_until_complete(external_id, context)


@dag(
    schedule=[BNS_BRONZE],  # FEATURE (Asset scheduling): runs when new bronze data lands
    start_date=datetime(2026, 12, 1),
    catchup=False,
    params={
        "demo_failures": Param(True, type="boolean", description="silver_to_gold and refresh_table_stats fail once on purpose, then recover."),
    },
    # FEATURE (Retries): every task retries twice, waiting 30s, then 60s (exponential backoff).
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30), "retry_exponential_backoff": 2.0},
    tags=["demo", "databricks", "spark"],
)
def databricks_tour():

    # 1) BRONZE -> SILVER
    # DatabricksSubmitRunOperator runs a notebook as a one-off Databricks run.
    # No cluster settings = serverless compute (all Free Edition has).
    #
    # FEATURE (Deferrable): after submitting, the task hands the waiting to the
    # triggerer and shows as "deferred" (purple). The Spark job can run for an
    # hour and use zero Airflow worker time.
    bronze_to_silver = DatabricksNotebookLineageOperator(
        task_id="bronze_to_silver",
        databricks_conn_id=DATABRICKS_CONN_ID,
        run_name="airflow_bronze_to_silver",
        tasks=[
            {
                "task_key": "bronze_to_silver",
                "notebook_task": {"notebook_path": f"{NOTEBOOK_DIR}/01_bronze_to_silver", "source": "WORKSPACE"},
            }
        ],
        deferrable=True,
        wait_for_termination=True,  # needed for deferrable to actually wait
        lineage_inputs=["bronze.customers", "bronze.accounts", "bronze.transactions"],
        lineage_outputs=["silver.customers", "silver.accounts", "silver.transactions"],
    )

    # 2) SILVER -> GOLD
    # FEATURE (Durable execution): right after submitting, the operator saves the
    # Databricks run ID in the task state store. If the task dies mid-run, the
    # retry RECONNECTS to the same Databricks run instead of starting a duplicate.
    # With demo_failures on, try 1 crashes on purpose right after submitting.
    # Check: try 2's log says "Reconnecting to existing job" (or "Job already
    # completed successfully"), and Databricks > Jobs & Pipelines > Job runs
    # shows only ONE silver_to_gold run.
    silver_to_gold = CrashAfterSubmitOperator(
        task_id="silver_to_gold",
        databricks_conn_id=DATABRICKS_CONN_ID,
        run_name="airflow_silver_to_gold",
        tasks=[
            {
                "task_key": "silver_to_gold",
                "notebook_task": {"notebook_path": f"{NOTEBOOK_DIR}/02_silver_to_gold", "source": "WORKSPACE"},
            }
        ],
        durable=True,  # the default, written out for the demo (needs deferrable=False, the default)
        lineage_inputs=["silver.customers", "silver.accounts", "silver.transactions"],
        lineage_outputs=["gold.province_summary"],
    )

    # 3) REFRESH TABLE STATISTICS
    # FEATURE (Task state store): a small key/value store that belongs to this
    # task and survives retries. We save a checkpoint after each table. With
    # demo_failures on, try 1 crashes after 2 tables, and try 2 skips straight
    # to table 3 instead of starting over.
    @task
    def refresh_table_stats(**context):
        tables = ["silver.customers", "silver.accounts", "silver.transactions", "gold.province_summary"]
        state = context["task_state_store"]
        done = state.get("done", default=[])
        print(f"Already done on an earlier try: {done}")

        hook = DatabricksSqlHook(databricks_conn_id=DATABRICKS_CONN_ID, http_path=SQL_WAREHOUSE_HTTP_PATH)
        for table in tables:
            if table in done:
                continue
            hook.run(f"ANALYZE TABLE bns_poc.{table} COMPUTE STATISTICS")
            done.append(table)
            state.set("done", done)  # checkpoint
            print(f"Finished {table}")

            if context["params"]["demo_failures"] and context["ti"].try_number == 1 and len(done) == 2:
                raise RuntimeError("Simulated crash after 2 tables. The retry resumes from table 3.")

        state.delete("done")  # all finished: the next run starts fresh

    bronze_to_silver >> silver_to_gold >> refresh_table_stats()


databricks_tour()
