# Daily order pipeline

[The Airflow DAG](ecommerce_daily.py) runs at 02:00 UTC with catchup disabled and one active run. Bronze, Silver and Gold run as separate Spark processes. The final task runs dbt against three exported snapshots. A failed command fails its task and blocks downstream processing.

## Local setup

Use Python 3.12 and Java 17 on Linux or macOS. Run these commands from the repository root. Separate environments keep the Airflow constraints independent of dbt and Spark.

```bash
python3.12 -m venv .venv-spark
python3.12 -m venv .venv-dbt
python3.12 -m venv .venv-airflow
.venv-spark/bin/pip install -r requirements.txt
.venv-dbt/bin/pip install -r analytics/requirements.txt
.venv-airflow/bin/pip install -r dags/requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt

export ECOMMERCE_ROOT="$PWD"
export SPARK_PYTHON="$PWD/.venv-spark/bin/python"
export DBT_BIN="$PWD/.venv-dbt/bin/dbt"
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=false
```

The first Spark job resolves the Delta Lake jars from Maven. For offline execution, set `DELTA_JARS` to the comma-separated absolute paths of the Delta Spark 2.12 and Delta Storage 3.1.0 jars.

## Run once

```bash
"$SPARK_PYTHON" scripts/daily_batch.py all
(cd analytics && "$DBT_BIN" build --profiles-dir .)
```

## Test and schedule the DAG

```bash
.venv-airflow/bin/airflow db migrate
.venv-airflow/bin/airflow dags test ecommerce_daily 2026-01-15
.venv-airflow/bin/airflow standalone
```

Unpause `ecommerce_daily` in the local Airflow UI to enable the schedule. Keep the environment variables available to the scheduler and workers. The example assumes one host with shared paths.

## Input, retries and checks

The default input is [two orders](../examples/daily/orders.json). To feed new batches, set `ORDER_FILE` to a local JSON Lines file. Publish a complete file by atomic rename before the run. Keep it unchanged while the run or a retry is in progress.

- Each distinct file digest identifies one Delta transaction. Replaying identical bytes skips a duplicate Bronze append. A changed file creates a new append. Silver picks the latest record per order ID from the entire Bronze history.
- The scheduled job uses `data/daily` by default. Set `DAILY_LAKE` to an absolute directory to change this. Use the same value for Spark and dbt.
- Gold rebuilds the three tables. Spark reads each current Delta snapshot and exports it to Parquet. dbt rebuilds corresponding DuckDB tables and checks customer IDs, payment methods, merchant-day and product-merchant uniqueness, and order and revenue totals across tables.
- These are local full rebuilds. Run dbt after the export task finishes. A failure can leave partially refreshed files. Rerun Gold before consuming those exports.
