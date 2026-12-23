"""Run one scheduled layer in a fresh Spark process, using local immutable inputs."""
import argparse
import hashlib
import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.run_pipeline import run_silver, run_gold
from src.config.pipeline_config import PipelineConfig
from src.layers.bronze_layer import BronzeLayer


def ingest(spark, config, source):
    if not source.is_file() or not source.stat().st_size:
        raise ValueError(f"Expected a nonempty order file at {source}")
    with source.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    # A retry of identical input must not append a second copy to Bronze.
    spark.conf.set("spark.databricks.delta.write.txnAppId", "orders-" + digest)
    spark.conf.set("spark.databricks.delta.write.txnVersion", "0")
    try:
        BronzeLayer(spark, config).ingest_batch("orders", str(source))
    finally:
        for key in ("txnAppId", "txnVersion"):
            spark.conf.unset("spark.databricks.delta.write." + key)


def run(spark, layer):
    config = PipelineConfig()
    config.paths.base_path = os.getenv("DAILY_LAKE", "data/daily")
    if layer in ("bronze", "all"):
        ingest(spark, config, Path(os.getenv("ORDER_FILE", "examples/daily/orders.json")))
    if layer in ("silver", "all"):
        run_silver(spark, config)
    if layer in ("gold", "all"):
        run_gold(spark, config)
        # Read committed Delta snapshots. Globbing the table itself includes obsolete files.
        for table in ("merchant_daily_summary", "customer_360", "product_performance"):
            current = spark.read.format("delta").load(config.paths.get_table_path("gold", table))
            current.write.mode("overwrite").parquet(f"{config.paths.base_path}/exports/{table}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("layer", choices=["bronze", "silver", "gold", "all"])
    args = parser.parse_args()
    builder = (SparkSession.builder.appName("daily-" + args.layer)
               .master(os.getenv("SPARK_MASTER", "local[2]"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.databricks.delta.snapshotPartitions", "4"))
    if os.getenv("DELTA_JARS"):
        builder = builder.config("spark.jars", os.environ["DELTA_JARS"])
    else:
        builder = configure_spark_with_delta_pip(builder)
    session = builder.getOrCreate()
    try:
        run(session, args.layer)
    finally:
        session.stop()
