"""Run on one host or mount the same project and data on each worker."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task


@dag(
    dag_id="ecommerce_daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def ecommerce_daily():
    @task
    def execute(layer):
        import os
        import subprocess
        from pathlib import Path

        root = Path(os.environ["ECOMMERCE_ROOT"]).resolve(strict=True)
        env = dict(os.environ)
        env["DAILY_LAKE"] = str((root / env.get("DAILY_LAKE", "data/daily")).resolve())
        if layer == "dbt":
            command = [env["DBT_BIN"], "build", "--profiles-dir", "."]
            cwd = root / "analytics"
        else:
            env["PYSPARK_PYTHON"] = env["SPARK_PYTHON"]
            command = [env["SPARK_PYTHON"], "scripts/daily_batch.py", layer]
            cwd = root
        subprocess.run(command, cwd=cwd, env=env, check=True)

    bronze, silver, gold, checks = [
        execute.override(task_id=name)(name) for name in ("bronze", "silver", "gold", "dbt")
    ]
    bronze >> silver >> gold >> checks


daily = ecommerce_daily()
