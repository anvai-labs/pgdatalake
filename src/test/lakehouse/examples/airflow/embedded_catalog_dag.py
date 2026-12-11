"""Run with run_demo.py from this directory."""
import os
from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), catchup=False)
def embedded_catalog():
    @task
    def embedded_python():
        from catalog_demo import python_read
        return python_read()

    @task
    def embedded_postgres(profile):
        from catalog_demo import postgres_read
        return postgres_read(profile)

    @task
    def compare(receipts):
        if not all(result == receipts[0] for result in receipts):
            raise ValueError(f"reader receipts disagree: {receipts}")
        print("Verified catalog readers", receipts[0])

    results = [embedded_python(), embedded_postgres.override(task_id="postgres_file_fdw")("local")]
    if os.environ.get("PGDATALAKE_DEMO_LAKEKEEPER") == "1":
        results.append(embedded_postgres.override(task_id="postgres_lakehouse_fdw")("lakekeeper"))
    compare(results)


example = embedded_catalog()

if __name__ == "__main__":
    run = example.test()
    if run.state != "success":
        raise SystemExit(f"Airflow run ended with {run.state}")
