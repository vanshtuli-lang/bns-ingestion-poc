"""
Hello World: a minimal DAG used to confirm a deployment works end to end.
"""

from datetime import datetime

from airflow.sdk import dag, task


@dag(
    schedule=None,  # Manual trigger only.
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["demo", "deploy-test"],
)
def hello_world():
    @task
    def say_hello():
        print("Hello, World from Astro!")

    @task
    def confirm_deploy(**context):
        # Marker to confirm the 2026-12-17 deploy test reached the deployment.
        print(f"Deploy test v2 (2026-12-17) ran for run_id={context['run_id']}")

    say_hello() >> confirm_deploy()


hello_world()
