# Spark jobs

This directory contains the Spark application, runtime configuration, processing entry points, tests, and reporting outputs.

See the [repository README](../README.md) for the end-to-end setup and [system architecture](../docs/ARCHITECTURE.md) for the data contract, processing design, and runtime paths. Run the commands below with the working directory set to `spark/`, because the configured data and checkpoint paths are relative to that directory.

## Application layout

| Path | Responsibility |
|---|---|
| `app/consumers/` | Kafka consumer |
| `app/parsers/` | Kafka message parsing |
| `app/producer/` | Sample Kafka order-event producer |
| `app/data/` | Sample input data and raw CSV datasets |
| `app/schemas/` | Spark schemas |
| `app/services/` | Streaming, Silver, and Gold services |
| `app/session/` | Spark session configuration |
| `app/transformers/` | Data-quality rules and transformations |
| `app/utils/` | Shared utilities |
| `config/settings.py` | Kafka, storage, and checkpoint settings |
| `tests/` | Consumer and validation tests |
| `bi_export/` | Generated CSV reporting outputs |
| `powerbi/` | Power BI report and preview |

## Entry points

Run these commands from the `spark/` directory.

| Command | Function |
|---|---|
| `python run_bronze.py` | Start the long-running Kafka Structured Streaming job that writes Bronze |
| `python app/producer/producer.py` | Publish the sample order events to Kafka |
| `python run_silver_batch.py` | Read Bronze, validate and transform records, and write Silver/quarantine |
| `python run_silver.py` | Additional Silver entry point; check its implementation before choosing it over the batch entry point |
| `python run_gold.py` | Aggregate Silver data into Gold datasets |
| `python tests/validate_gold_metrics.py` | Compare overall Gold metrics with Silver-derived values |
| `python export_gold_to_csv.py` | Export Gold datasets to CSV under `bi_export/` |
| `python inspect_duplicates.py` | Inspect duplicate order IDs in Bronze |
| `python tests/validate_gold.py` | Run the additional Gold validation utility |

Start Kafka from the repository root before running the producer or Bronze stream. The producer sends sample events to the `orders` topic at the configured host broker address. Start the Bronze stream before publishing events so it can consume the messages.

## Dependencies and configuration

Install the dependencies listed in this directory's `requirements.txt` in a PySpark-compatible Python environment:

```powershell
python -m pip install -r requirements.txt
```

Kafka connection details, topic name, data paths, and checkpoint locations are configured in `config/settings.py`. Spark session and Kafka connector configuration are in `app/session/spark_session.py`. Confirm that the Kafka connector matches the installed Spark and Scala versions.

## Run the processing sequence

From the repository root, start Kafka:

```powershell
docker compose up -d
```

In a Spark terminal:

```powershell
Set-Location spark
python run_bronze.py
```

In another terminal, publish sample events:

```powershell
Set-Location spark
python app/producer/producer.py
```

After Bronze data has been written, run the batch processing and reporting jobs:

```powershell
Set-Location spark
python run_silver_batch.py
python run_gold.py
python tests/validate_gold_metrics.py
python export_gold_to_csv.py
```

## Output locations

The application settings define the Bronze, Silver, Quarantine, and checkpoint paths relative to the Spark working directory. Gold datasets are written under `gold/`; CSV exports are written under `bi_export/`.

Silver and Gold batch jobs use overwrite behavior for their outputs. Treat the CSVs as generated reporting snapshots and regenerate them from Gold rather than editing them manually.

## Docker

Build the Spark image from this directory:

```powershell
docker build -t ecommerce-spark:latest .
```

The root Kafka Compose stack, Spark Compose configuration, and Airflow Compose stack are separate. When Spark runs inside a container, configure Kafka networking and bind-mounted data paths for that container; `localhost:9092` inside a container does not automatically refer to the host broker.
