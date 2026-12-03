"""
Databricks Tour: three ways Airflow works with Databricks and Spark.

1. Write data into a Databricks table with SQL (DatabricksSqlOperator).
2. Run an existing Databricks Job and wait for it (DatabricksRunNowOperator).
3. Write PySpark code directly in an Airflow task (@task.pyspark).

Assumes an Airflow Connection called "databricks_default" (workspace URL + token).
Replace the REPLACE_ME values below with your own warehouse and job.
"""

from datetime import datetime

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.sdk import dag, task

DATABRICKS_CONN_ID = "databricks_default"  # Credentials live in the Airflow Connection, not in code.
SQL_WAREHOUSE_HTTP_PATH = "/sql/1.0/warehouses/REPLACE_ME"  # Databricks > SQL Warehouses > Connection details
DATABRICKS_JOB_ID = 123456789  # Databricks > Jobs & Pipelines > your job > Job ID


@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2},
    tags=["demo", "getting-started", "databricks"],
)
def databricks_tour():

    # 1) ADD DATA TO DATABRICKS
    # Runs SQL on a Databricks SQL Warehouse. You can pass a list of statements;
    # they run in order. {{ ds }} is replaced with the run's date (e.g. 2026-12-03).
    add_data = DatabricksSqlOperator(
        task_id="add_data_to_databricks",
        databricks_conn_id=DATABRICKS_CONN_ID,
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql=[
            "CREATE TABLE IF NOT EXISTS bns_poc.bronze.airflow_demo (run_date DATE, branch STRING, deposits DOUBLE)",
            # Delete-then-insert: re-running the same day replaces its rows instead of duplicating them.
            "DELETE FROM bns_poc.bronze.airflow_demo WHERE run_date = '{{ ds }}'",
            """INSERT INTO bns_poc.bronze.airflow_demo VALUES
                ('{{ ds }}', 'Toronto', 1500.00),
                ('{{ ds }}', 'Halifax', 820.50),
                ('{{ ds }}', 'Vancouver', 1210.25)""",
        ],
    )

    # 2) RUN A DATABRICKS JOB
    # Triggers a Job that already exists in Databricks (notebooks, Python, dbt...),
    # then waits for it to finish. If the job fails, this task fails too, and
    # Airflow's retries kick in. The task has a link straight to the run in Databricks.
    run_job = DatabricksRunNowOperator(
        task_id="run_databricks_job",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=DATABRICKS_JOB_ID,
        job_parameters={"run_date": "{{ ds }}", "table": "bns_poc.bronze.airflow_demo"},  # Values your job can read.
        # Waiting is handed to Airflow's lightweight triggerer, so a long job
        # doesn't tie up a worker while it runs.
        deferrable=True,
    )

    # 3) PYSPARK, NATIVELY IN AIRFLOW
    # @task.pyspark hands your function a ready-to-use Spark session. You write
    # normal PySpark; Airflow takes care of starting and stopping Spark.
    # With no conn_id, Spark runs locally on the Airflow worker, which is great for small data.
    # For big data, point conn_id at a Spark cluster or use Databricks (step 2).
    @task.pyspark
    def summarize_with_pyspark(spark, sc):
        df = spark.createDataFrame(
            [("Toronto", 1500.00), ("Halifax", 820.50), ("Vancouver", 1210.25), ("Toronto", 300.00)],
            ["branch", "deposits"],
        )
        summary = df.groupBy("branch").sum("deposits").withColumnRenamed("sum(deposits)", "total")
        summary.show()  # Prints a table in the task logs.

        # Return plain Python data (not a DataFrame) so Airflow can pass it on.
        return {row["branch"]: row["total"] for row in summary.collect()}

    # Load data, THEN run the job that processes it. PySpark runs in parallel.
    add_data >> run_job
    summarize_with_pyspark()


databricks_tour()
