# Ecommerce data lakehouse

[![CI](https://github.com/Nirrajkadam/ecommerce-data-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Nirrajkadam/ecommerce-data-lakehouse/actions/workflows/ci.yml)
[![PySpark](https://img.shields.io/badge/PySpark-3.5.1-blue.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.1.0-blue.svg)](https://delta.io/)

This project uses PySpark and Delta Lake to process synthetic ecommerce events. It explores two problems in Spark jobs. A single merchant can account for much of the traffic, leaving some tasks with more work than others. Frequent writes can also produce many small files that take time to open and scan.

[Batch setup](#getting-started) · [Benchmark notes](#benchmark-notes) · [Tests](tests/)

## Architecture and data flow

The [pipeline runner](scripts/run_pipeline.py) has separate batch and streaming paths.

| Stage | Batch | Streaming |
| --- | --- | --- |
| [Bronze](src/layers/bronze_layer.py) | Reads orders, clickstream and inventory from local JSON files when present. | Reads the orders and clickstream Kafka topics into Delta tables. |
| [Silver](src/layers/silver_layer.py) | Filters invalid orders, deduplicates by order ID and joins merchant details. | Cleans order micro-batches and merges them into the Silver orders table. |
| [Gold](src/layers/gold_layer.py) | Builds merchant daily summaries, customer profiles and product metrics. | Updates the daily merchant summary from Silver orders. |

The [event generator](src/ingestion/kafka_producer.py) gives one merchant a higher sampling weight and sometimes substitutes missing or placeholder merchant IDs. The distribution varies between runs.

## Handling uneven workloads

[SkewHandler](src/optimizations/skew_handler.py) separates missing keys before the join. When the merchant table is small enough, Spark can broadcast it to workers so the order rows do not need to move between workers for that join.

For the daily summary, the pipeline hashes order IDs into buckets. It calculates partial sums and counts by merchant, date and bucket, then combines them by merchant and date. Keeping both grouping columns separate preserves the date even when the merchant ID is missing. [The regression test](tests/test_layers.py) checks this with orders on two different days.

The following excerpt illustrates the two aggregation steps.

```python
from pyspark.sql.functions import col, count, lit, pmod, sum, xxhash64

# Stage 1: Partial aggregation using deterministic salt derived from stable ID
salted_df = df.withColumn(
    "_salt",
    pmod(xxhash64(col("order_id")), lit(10)).cast("int")
)

# Group natively on composite columns + _salt (avoids string concatenation null bugs)
partial_agg = salted_df.groupBy("merchant_id", "event_date", "_salt").agg(
    sum("total_amount").alias("_partial_sum"),
    count("order_id").alias("_partial_count")
)

# Stage 2: Final roll-up on native business keys
final_agg = partial_agg.groupBy("merchant_id", "event_date").agg(
    sum("_partial_sum").alias("total_revenue"),
    sum("_partial_count").alias("total_orders")
)
```

---

## Managing small files

The number of output files depends on the data, partition layout and write tasks. For example, a job that writes two files every 30 seconds produces 5,760 files in a day if every trigger writes data.

### Partitioning writes by date
A common pitfall is executing `df.repartition(N, "event_date")`. Because Spark hashes strictly on `event_date`, all records belonging to a single day hash to the **exact same partition**, leaving the other `N-1` partitions completely empty.

The [write helper](src/optimizations/compaction.py) can also hash an identifier to spread rows within a date across more partitions. This example illustrates the approach.

```python
from pyspark.sql.functions import col, lit, pmod, xxhash64

target_file_size_mb = 256
estimated_size_mb = (df.count() * estimated_row_bytes) / (1024 * 1024)
optimal_partitions = max(1, min(200, int(estimated_size_mb / target_file_size_mb) + 1))

if optimal_partitions > 1:
    # Intra-date distribution: combines date partition with deterministic hash bucket
    bucket_expr = pmod(xxhash64(col("order_id")), lit(optimal_partitions))
    df = df.repartition(optimal_partitions, col("event_date"), bucket_expr)
else:
    df = df.repartition(1, col("event_date"))

df.write.format("delta").partitionBy("event_date").mode("append").save(table_path)
```

### Compaction

[The compaction script](scripts/run_compaction.py) inspects file sizes and runs Delta table maintenance. Run it separately after creating a table. For example, use `python scripts/run_compaction.py --layer bronze --table orders` for Bronze orders.

## Order updates

Simple `dropDuplicates(["order_id"])` calls do not guarantee that the latest record survives.

The Silver layer filters out missing order IDs and nonpositive totals. It orders each group by the available timestamps and status. When all three columns are present, the window works as follows.

```python
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number

# Reference: src/layers/silver_layer.py
window_spec = Window.partitionBy("order_id").orderBy(
    col("event_timestamp").desc_nulls_last(),
    col("_ingestion_timestamp").desc_nulls_last(),
    col("order_status").desc_nulls_last()
)

cleaned_orders = (
    orders_df
    .filter(col("order_id").isNotNull())
    .filter(col("total_amount") > 0)
    .withColumn("_row_num", row_number().over(window_spec))
    .filter(col("_row_num") == 1)
    .drop("_row_num")
)
```

The streaming Silver layer updates matching order IDs when the incoming event timestamp is at least as recent as the stored timestamp. If a merge fails, the code falls back to appending rows. Gold adds each micro-batch’s totals to the existing summary. Replaying a batch can therefore double-count an order.

## Benchmark notes

The [saved results](docs/benchmarks/benchmark_results.json) and [report](docs/benchmarks/BENCHMARKS.md) describe a local experiment with synthetic data. The saved experiment used different settings from the current [benchmark script](scripts/run_benchmarks.py). The report describes 16 salt buckets and 1,000 merchant records. The current code uses 10 buckets and generates a dimension from 12 merchant IDs.

For a comparison on your own machine, run the benchmark after installation. It times joins, compares regular and salted aggregation, and measures file counts and filtered scans before and after a Parquet rewrite. The scan test uses plain Parquet files. Delta table maintenance is a separate operation.

Running the script replaces the two files in `docs/benchmarks/` and clears its temporary directory at `data/benchmark_compaction/`. Record the environment and code revision with any timings you share.

## Diagnosing slow tasks

In the Spark UI, compare task duration and shuffle read sizes within the same stage. A few long tasks with much larger inputs suggest skew. Check memory and disk spill before changing the partition count. To investigate small files, compare file counts and sizes for the affected dates.

## Directory Structure

```
ecommerce-data-lakehouse/
├── .github/
│   └── workflows/
│       └── ci.yml              # Automated GitHub Actions test pipeline
├── .gitignore
├── docker-compose.yml          # Kafka, Zookeeper, Kafka UI, and Spark cluster
├── Makefile                    # Standard operational targets
├── pyproject.toml              # Build and dependency configuration
├── requirements.txt            # Python dependencies (pinned to Spark 3.5.1 / Delta 3.1.0)
├── README.md                   # Technical documentation
├── docs/
│   └── benchmarks/
│       ├── BENCHMARKS.md       # Measured benchmark report
│       └── benchmark_results.json # Raw benchmark output
├── notebooks/
│   ├── 01_data_skew_analysis.py       # Walkthrough: skew analysis and mitigation
│   └── 02_small_files_analysis.py     # Walkthrough: file layout and compaction
├── scripts/
│   ├── demo_skew_fix.py        # Benchmark: naive vs. optimized join strategies
│   ├── demo_compaction.py      # Simulation: micro-batch fragmentation and compaction
│   ├── generate_sample_data.py # Data generator for realistic skewed datasets
│   ├── run_benchmarks.py       # Automated benchmark artifact generator
│   ├── run_pipeline.py         # Batch and streaming pipeline execution driver
│   └── run_compaction.py       # Delta Lake table compaction utility
├── src/
│   ├── config/
│   │   ├── pipeline_config.py  # Environment settings, topic mappings, path definitions
│   │   └── spark_config.py     # AQE, packages, broadcast, and Delta Lake configurations
│   ├── ingestion/
│   │   ├── kafka_consumer.py   # PySpark Structured Streaming ingestion
│   │   └── kafka_producer.py   # Event generator with configured key skew
│   ├── layers/
│   │   ├── bronze_layer.py     # Raw ingestion with audit metadata
│   │   ├── silver_layer.py     # Window deduping, Delta MERGE, and skew-aware joins
│   │   └── gold_layer.py       # Multi-column deterministic salted aggregations
│   ├── optimizations/
│   │   ├── compaction.py       # Compaction engine and file size monitoring
│   │   ├── skew_handler.py     # Key isolation, broadcast joins, and salting
│   │   └── write_optimizer.py  # Write-time partition tuning with intra-date bucketing
│   ├── schemas/
│   │   └── ecommerce_schemas.py # StructType definitions for all domains
│   └── utils/
│       ├── logger.py           # Structured JSON logging with execution metrics
│       └── metrics.py          # Distribution analysis and file statistics
└── tests/
    ├── conftest.py             # Fixtures for PySpark testing and skewed datasets
    ├── test_compaction.py      # Tests for write optimization and intra-date bucketing
    ├── test_layers.py          # Tests for latest-order deduplication and null-key safety
    └── test_skew_handler.py    # Tests for skew detection, isolation, and salting
```

---

## Getting Started

### Prerequisites
- Python 3.10 or 3.11
- Java 11 or 17 (required for Apache Spark)
- Docker and Docker Compose (optional, for local Kafka / Spark cluster)

### Environment Setup
```bash
git clone https://github.com/Nirrajkadam/ecommerce-data-lakehouse.git
cd ecommerce-data-lakehouse

python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### Running Demonstrations and Pipelines

#### 1. Execute Benchmark Suite
```bash
python scripts/run_benchmarks.py
```

#### 2. Run the Batch Pipeline
```bash
# Generate sample records with skewed merchant distribution
python scripts/generate_sample_data.py --orders 100000 --clickstream 200000

# Execute all layers (Bronze -> Silver -> Gold)
python scripts/run_pipeline.py --layer all --mode batch

# Compact the Bronze orders table
python scripts/run_compaction.py --layer bronze --table orders
```

#### 3. Run the Streaming Pipeline

Start a Kafka broker at `localhost:9092`. The Compose file below provides one. For a local demo, run the batch example first so that the source Delta tables exist, then publish sample events and start the streams.

```bash
python -m src.ingestion.kafka_producer --mode batch --type orders --count 1000
python -m src.ingestion.kafka_producer --mode batch --type clickstream --count 2000
python scripts/run_pipeline.py --layer all --mode streaming --duration 60
```

### Running Automated Test Suite
```bash
pytest tests/ -v
```

---

## Local Container Infrastructure

To run the Kafka broker, Kafka UI, and Spark cluster locally:

```bash
docker compose up -d
```

- Spark Master UI: `http://localhost:8080`
- Kafka UI: `http://localhost:8085`

To stop containers:
```bash
docker compose down
```

---

## Author and License

- **Author**: Niraj Kadam ([GitHub Profile](https://github.com/Nirrajkadam))
- **Repository**: [ecommerce-data-lakehouse](https://github.com/Nirrajkadam/ecommerce-data-lakehouse)
- **License**: MIT License
