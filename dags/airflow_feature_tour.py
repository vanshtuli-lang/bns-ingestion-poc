"""
Airflow Feature Tour: a tiny DAG that shows off what Airflow does for you.

The "work" is trivial (convert Canadian dollars into a few currencies and
print the result). Read the numbered FEATURE comments, then trigger the DAG
and watch each feature happen in the Airflow UI.
"""

from datetime import datetime, timedelta

from airflow.sdk import Param, TriggerRule, dag, task


@dag(
    schedule="@daily",  # Run once a day, automatically.
    start_date=datetime(2026, 12, 1),
    catchup=False,  # Don't back-fill every day missed since start_date.
    tags=["demo", "getting-started"],
    # FEATURE 1 (Params): these become a form when you click "Trigger" in the UI.
    params={
        "amount_cad": Param(100, type="number", description="Canadian dollars to convert"),
        "dry_run": Param(False, type="boolean", description="Preview only, don't 'save' anything"),
    },
    # FEATURE 2 (Retries): settings applied to EVERY task in this DAG.
    default_args={
        "retries": 3,  # If a task fails, try again up to 3 more times...
        "retry_delay": timedelta(seconds=5),  # ...waiting 5 seconds before the first retry...
        "retry_exponential_backoff": True,  # ...and longer after each failure (5s, 10s, 20s).
    },
)
def airflow_feature_tour():

    # FEATURE 3 (TaskFlow): @task turns any Python function into an Airflow task.
    # Whatever it returns is handed to the next task automatically.
    @task
    def get_exchange_rates(ti):
        # FEATURE 2 in action: we fail on purpose on the first attempt, like a
        # flaky API would. Airflow retries by itself, and the UI shows both attempts.
        if ti.try_number == 1:
            raise ConnectionError("Simulated network error. Airflow will retry this for us!")

        print(f"Attempt {ti.try_number} worked!")
        return [
            {"currency": "USD", "rate": 0.71},
            {"currency": "EUR", "rate": 0.67},
            {"currency": "MXN", "rate": 12.95},
        ]

    # FEATURE 4 (Dynamic task mapping): .expand() further down runs this task
    # once PER currency, in parallel. Add a currency and you get a new task, no code changes.
    @task
    def convert(rate, params):
        amount = round(params["amount_cad"] * rate["rate"], 2)
        print(f"{params['amount_cad']} CAD = {amount} {rate['currency']}")
        return f"{amount} {rate['currency']}"

    # FEATURE 5 (Branching): pick which task runs next, at run time.
    # The other path is skipped (shown in pink in the UI).
    @task.branch
    def choose_path(params):
        return "preview_results" if params["dry_run"] else "save_results"

    @task
    def preview_results(results):
        # "results" collects the output of every convert task above.
        print(f"DRY RUN, nothing saved. Results would be: {list(results)}")

    @task
    def save_results(results):
        print(f"Saved: {list(results)}")

        # FEATURE 6 (autocommit=False): in a real pipeline this step would write
        # to a database. Airflow's SQL operators can run several statements as ONE
        # transaction: if any statement fails, none of them are saved.
        #
        #   SQLExecuteQueryOperator(
        #       task_id="save_results",
        #       conn_id="databricks_default",   # credentials live in an Airflow Connection
        #       sql=["DELETE ...", "INSERT ..."],
        #       autocommit=False,               # all-or-nothing
        #   )

    # FEATURE 7 (Trigger rules): normally a task runs only when ALL upstream tasks
    # succeed. Here one branch is always skipped, so we say "run if nothing failed".
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def done():
        print("All done!")

    # Wire it all together. Passing one task's output into another also sets
    # the order they run in (the arrows in the Graph view).
    results = convert.expand(rate=get_exchange_rates())
    choose_path() >> [preview_results(results), save_results(results)] >> done()


airflow_feature_tour()
