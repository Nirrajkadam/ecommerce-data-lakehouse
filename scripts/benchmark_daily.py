"""Compare daily aggregations on one cached million-row input using Spark event logs."""
import json
import platform
import sys
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.optimizations.skew_handler import SkewHandler


def task_metrics(directory, runs):
    stages = {}
    for path in Path(directory).glob("*"):
        if path.name.startswith(".") or not path.is_file():
            continue
        with path.open() as log:
            for line in log:
                event = json.loads(line)
                if event["Event"] == "SparkListenerStageSubmitted":
                    group = (event.get("Properties") or {}).get("spark.jobGroup.id")
                    stages[event["Stage Info"]["Stage ID"]] = group
                if event["Event"] != "SparkListenerTaskEnd":
                    continue
                group = stages.get(event["Stage ID"])
                if group not in runs:
                    continue
                info, metrics = event["Task Info"], event["Task Metrics"]
                if event["Task End Reason"]["Reason"] != "Success":
                    raise RuntimeError("Task failure invalidates comparison")
                run = runs[group]
                run["tasks"] += 1
                run["max_task_ms"] = max(run["max_task_ms"], info["Finish Time"] - info["Launch Time"])
                run["disk_spill_bytes"] += metrics["Disk Bytes Spilled"]
                run["memory_spill_bytes"] += metrics["Memory Bytes Spilled"]
    if not all(run["tasks"] for run in runs.values()):
        raise RuntimeError("Missing stage or task metrics")


def measure(directory):
    spark = (SparkSession.builder.master("local[2]").appName("daily-skew")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.adaptive.enabled", "false")
             .config("spark.eventLog.enabled", "true")
             .config("spark.eventLog.compress", "false")
             .config("spark.eventLog.dir", Path(directory).as_uri()).getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    runs = {}
    try:
        df = spark.range(1_000_000, numPartitions=8).selectExpr(
            "id as order_id",
            "if(id % 10 < 6, 1, 2 + id % 11) as merchant_id",
            "date_add(date '2026-01-01', cast(id % 7 as int)) as event_date",
            "1 + id % 10000 as cents").cache()
        if df.count() != 1_000_000:
            raise RuntimeError("Incomplete input")
        keys = ["merchant_id", "event_date"]
        queries = {
            "plain": df.groupBy(*keys).agg(F.sum("cents").alias("cents"),
                                             F.count("order_id").alias("order_id")),
            "salted": SkewHandler(spark).salted_aggregation(
                df, keys, {"cents": "sum", "order_id": "count"}, num_salts=10, id_col="order_id")
        }
        expected = None
        # A new physical query per action prevents cached exchange reuse.
        for i, name in enumerate(["plain", "salted"] + ["plain", "salted", "salted", "plain"] * 2):
            group = f"{i}-{name}"
            spark.sparkContext.setJobGroup(group, group)
            query = queries[name].select("*", F.lit(i).alias("trial"))
            start = perf_counter()
            rows = query.collect()
            elapsed = round((perf_counter() - start) * 1000, 3)
            values = sorted(tuple(row)[:-1] for row in rows)
            if expected is None:
                expected = values
            if values != expected or len(values) != 84 or sum(v[-1] for v in values) != 1_000_000:
                raise RuntimeError("Aggregations disagree or rows are missing")
            if i >= 2:
                runs[group] = dict(variant=name, wall_ms=elapsed, tasks=0, max_task_ms=0,
                                   disk_spill_bytes=0, memory_spill_bytes=0)
        result = dict(spark=spark.version, python=platform.python_version(),
                      java=spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
                      master=spark.sparkContext.master, shuffle_partitions=16, aqe=False,
                      rows=1_000_000, hot_merchant_rows=600_000, groups=len(expected),
                      salt_buckets=10, runs=runs)
    finally:
        spark.stop()
    task_metrics(directory, runs)
    result["summary"] = {}
    for name in queries:
        trials = [run for run in runs.values() if run["variant"] == name]
        result["summary"][name] = dict(
            median_wall_ms=round(median(r["wall_ms"] for r in trials), 3),
            max_task_ms=max(r["max_task_ms"] for r in trials),
            disk_spill_bytes=sum(r["disk_spill_bytes"] for r in trials),
            memory_spill_bytes=sum(r["memory_spill_bytes"] for r in trials))
    return result


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        result = measure(directory)
    output = Path("docs/benchmarks/daily_skew.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(result["summary"])
