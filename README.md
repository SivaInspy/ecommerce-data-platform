# Real-Time E-Commerce Data Platform

An end-to-end e-commerce data engineering project built around Apache Kafka, Apache Spark Structured Streaming, PySpark, Docker, Apache Airflow, Parquet, and Power BI.

The platform publishes order events to Kafka, ingests them into the Bronze layer with Spark Structured Streaming, validates and transforms data into Silver, creates business aggregates in Gold, validates the analytical outputs, and exports reporting datasets for Power BI.

> **Repository layout and entry points have been reorganized.** The producer and sample data now live under `spark/app/`, and the former Bronze `run.py` entry point is now `spark/run_bronze.py`. Use the paths and commands in this README rather than older examples that refer to the previous layout.

---

## Architecture

```mermaid
flowchart TD
    A[Order Events] --> B[Python Kafka Producer]
    B --> C[Kafka - orders topic]
    C --> D[Spark Structured Streaming]
    D --> E[Bronze Parquet]
    E --> F[Silver Batch Processing]
    F --> G[Valid and Deduplicated Records]
    F --> H[Quarantine - Invalid Records]
    G --> I[Gold Aggregations]
    I --> J[Gold Validation]
    I --> K[BI CSV Export]
    K --> L[Power BI Dashboard]
    M[Apache Airflow] -. orchestration .-> F
    M -. orchestration .-> I
    M -. orchestration .-> J
```

### End-to-end data flow

```text
spark/app/producer/producer.py
          |
          v
     Kafka (orders)
          |
          v
spark/run_bronze.py
          |
          v
   Bronze Parquet
          |
          v
spark/run_silver_batch.py
       /       \
      v         v
   Silver    Quarantine
      |
      v
spark/run_gold.py
      |
      +--> Gold validation
      |
      v
spark/export_gold_to_csv.py
      |
      v
  Power BI
```

Streaming ingestion is a separate, long-running process. The Airflow DAG orchestrates the batch Silver, Gold, and Gold-validation tasks; it does not start Kafka or the Bronze stream.

---

## Technology stack

| Technology | Role |
|---|---|
| Python | Producer and Spark application code |
| Apache Kafka | Event transport and buffering |
| Apache Spark / PySpark | Distributed processing |
| Spark Structured Streaming | Kafka-to-Bronze ingestion |
| Parquet | Columnar data storage |
| Docker / Docker Compose | Local service and Spark environments |
| Apache Airflow | Batch workflow orchestration |
| Power BI | Business intelligence and reporting |
| Git / GitHub | Version control and project hosting |

---

## Repository structure

The following is the current high-level layout. Runtime data and generated outputs are created under the Spark project; not every runtime directory is checked into Git.

```text
ecommerce-data-platform/
|
|-- airflow/
|   |-- dags/
|   |   `-- ecommerce_pipeline.py
|   |-- Dockerfile
|   |-- docker-compose.yml
|   `-- requirements.txt
|
|-- dashboard/
|   `-- README.md                 # Dashboard documentation pointer
|
|-- docker/
|   `-- README.md                 # Docker setup notes
|
|-- docs/
|   |-- ARCHITECTURE.md
|   |-- DATA_DEDUPLICATION.md
|   |-- TROUBLESHOOTING.md
|   `-- README.md
|
|-- images/
|   |-- Ecommerce.jpg
|   `-- README.md
|
|-- spark/
|   |-- app/
|   |   |-- consumers/            # Kafka consumer
|   |   |-- data/                 # Sample input data and raw datasets
|   |   |   `-- raw/
|   |   |-- parsers/              # Kafka JSON parsing
|   |   |-- producer/             # Kafka order-event producer
|   |   |-- schemas/              # Spark data schemas
|   |   |-- services/             # Streaming, Silver, and Gold services
|   |   |-- session/              # Spark session setup
|   |   |-- transformers/         # Data quality and transformations
|   |   `-- utils/                # Shared utilities and logging
|   |
|   |-- config/                   # Spark application settings
|   |-- tests/                    # Consumer and Gold validation tests
|   |-- bi_export/                # Reporting CSV snapshots
|   |-- powerbi/                  # Power BI report and preview
|   |-- run_bronze.py             # Bronze Kafka streaming entry point
|   |-- run_silver.py             # Silver entry point
|   |-- run_silver_batch.py       # Silver batch processing
|   |-- run_gold.py               # Gold aggregation
|   |-- export_gold_to_csv.py     # Gold-to-CSV export
|   |-- inspect_duplicates.py     # Duplicate inspection utility
|   |-- validate_gold.py          # Additional Gold validation
|   |-- validate_gold_metrics.py  # Gold vs. Silver metric validation
|   |-- Dockerfile
|   |-- docker-compose.yml
|   `-- README.md
|
|-- artifacts/                    # Local Hadoop/Windows runtime utilities
|-- docker-compose.yml             # Kafka and ZooKeeper
|-- requirements.txt
|-- .gitignore
`-- README.md
```

### Key locations

| Path | Responsibility |
|---|---|
| `spark/app/producer/` | Kafka producer implementation |
| `spark/app/data/` | Sample CSV inputs and raw data files |
| `spark/app/consumers/` | Kafka consumer implementation |
| `spark/app/parsers/` | Event parsing |
| `spark/app/schemas/` | Order schema definitions |
| `spark/app/transformers/` | Quality rules and data transformations |
| `spark/app/services/` | Streaming, Silver, and Gold processing services |
| `spark/config/settings.py` | Kafka topic, checkpoint, and data-path settings |
| `spark/bi_export/` | Generated Power BI CSV files |
| `spark/powerbi/` | Power BI report and dashboard preview |
| `airflow/dags/` | Airflow pipeline definition |
| `docs/` | Architecture, data semantics, and troubleshooting |

### Housekeeping and layout changes

- Consolidated producer implementation and sample/raw datasets under `spark/app/`.
- Moved the Bronze streaming command from `run.py` to `run_bronze.py`.
- Kept Spark processing entry points and Spark-specific configuration within `spark/`.
- Grouped application code by responsibility (consumer, parser, producer, schema, service, session, transformer, and utility).
- Retained root-level Docker Compose for Kafka and ZooKeeper, with separate Spark and Airflow Docker configurations.
- Added/retained component-level README files to make setup and ownership clearer.

---

## Prerequisites

- Docker Desktop with Docker Compose
- Python and dependencies compatible with the Spark and Kafka packages in this repository
- A Java runtime compatible with the installed PySpark distribution
- Power BI Desktop to open the report

Use the root requirements file for the root-level environment where applicable. Install the Spark dependencies for Spark jobs and the Airflow dependencies through the Airflow Docker image.

Example PowerShell setup:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

For Spark-specific dependencies:

```powershell
pip install -r spark\requirements.txt
```

Check the component requirements files if dependency installation has changed. The Spark Kafka connector must be compatible with the installed Spark and Scala versions.

---

## Run locally (Windows PowerShell)

Run the following from the repository root unless a step says otherwise.

### 1. Start Kafka and ZooKeeper

```powershell
docker compose up -d
docker compose ps
```

The root Compose project exposes Kafka at `localhost:9092` for host processes. The internal Compose listener is `kafka:29092`.

### 2. Start the Bronze streaming job

Open a new terminal:

```powershell
Set-Location spark
python run_bronze.py
```

Keep the process running while events are produced. Stop it with `Ctrl+C`. The job consumes JSON messages from the Kafka `orders` topic and appends parsed records to the Bronze Parquet output.

### 3. Publish order events

The producer code is now under `spark/app/producer/`. Inspect `spark/app/producer/README.md` for the current package instructions and run the producer using the entry point documented there. Ensure its Kafka bootstrap address is reachable from the process that runs it.

### 4. Run Silver, Gold, validation, and BI export

In a terminal whose working directory is `spark/`:

```powershell
python run_silver_batch.py
python run_gold.py
python tests/validate_gold_metrics.py
python export_gold_to_csv.py
```

The processing sequence is:

```text
Bronze
  |
  v
Silver validation and transformation
  |--------------------|
  v                    v
Silver Parquet      Quarantine Parquet
  |
  v
Gold aggregations
  |
  v
Gold metric validation
  |
  v
BI CSV export
```

The Spark paths are configured in `spark/config/settings.py` and are relative to the Spark working directory. Review those settings before running from a different working directory or inside Docker.

### 5. Open the Power BI report

Open `spark/powerbi/ecommerce-data-platform.pbix` in Power BI Desktop. Refresh or point the report to the CSV exports under `spark/bi_export/` as required.

---

## Pipeline components

### Producer and Kafka

The producer publishes JSON order events to the Kafka `orders` topic. Its implementation is located within `spark/app/producer/`; sample and raw CSV data are grouped in `spark/app/data/`.

The event schema is defined in `spark/app/schemas/order_schema.py`. The payload contains order, customer, product, price, payment, and event-time attributes.

### Bronze layer

`spark/run_bronze.py` starts Spark Structured Streaming. The stream reads from Kafka, parses the event value according to the order schema, and appends parsed records to the Bronze Parquet location. A checkpoint preserves streaming progress between restarts.

### Silver layer

`spark/run_silver_batch.py` reads Bronze data and applies validation and transformation rules. Valid records are written to Silver; invalid records are retained in Quarantine with an error reason.

Current quality checks include missing order ID, missing customer ID, missing price, invalid/non-positive price, and missing order time.

Deduplication uses exact-row semantics rather than assuming that `order_id` alone uniquely identifies a record. Two records that share an order ID but differ in other business attributes should not be collapsed just because their IDs match. See [DATA_DEDUPLICATION.md](docs/DATA_DEDUPLICATION.md).

### Gold layer

`spark/run_gold.py` creates the business-level analytical datasets:

| Dataset | Example fields |
|---|---|
| Revenue by category | `category`, `total_revenue`, `total_orders` |
| Revenue by city | `city`, `total_revenue`, `total_orders` |
| Overall metrics | `total_orders`, `total_revenue`, `average_order_value` |
| Sales trend | `order_date`, `total_orders`, `total_revenue` |

### Gold validation

`spark/validate_gold_metrics.py` compares the overall Gold metrics with independently computed values from Silver, including total order count, revenue, and average order value.

### BI export and Power BI

`spark/export_gold_to_csv.py` exports Gold datasets as CSV files under `spark/bi_export/`. Treat these CSVs as generated reporting outputs; regenerate them from Gold rather than editing them manually.

---

## Airflow orchestration

Airflow configuration and the DAG are in `airflow/`. The `ecommerce_data_pipeline` DAG runs these DockerOperator tasks sequentially:

```text
Silver batch processing
        |
        v
Gold processing
        |
        v
Gold metric validation
```

Start the Airflow stack from its directory:

```powershell
Set-Location airflow
docker compose up --build
```

Open `http://localhost:8080`, enable `ecommerce_data_pipeline`, and trigger it. Review [airflow/README.md](airflow/README.md) before running the DAG: build the Spark image, configure `SPARK_PROJECT_PATH` to the host's `spark/` directory, ensure Docker socket access, and generate Bronze data first. The DAG runs batch jobs; it does not launch Kafka or the Bronze streaming job.

---

## Docker

- Root `docker-compose.yml`: Kafka and ZooKeeper for local development.
- `spark/Dockerfile` and `spark/docker-compose.yml`: Spark image and Spark job execution.
- `airflow/Dockerfile` and `airflow/docker-compose.yml`: Airflow webserver, scheduler, metadata database, and DAG environment.

Build the Spark image from the Spark directory:

```powershell
Set-Location spark
docker build -t ecommerce-spark:latest .
```

Container networking and host-mounted paths must be configured for the environment in which the Spark job runs. In particular, `localhost:9092` inside a container refers to that container, not automatically to the host Kafka broker.

---

## Documentation

- [Documentation index](docs/README.md)
- [System architecture and data contract](docs/ARCHITECTURE.md)
- [Data deduplication decisions](docs/DATA_DEDUPLICATION.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)
- [Spark jobs and entry points](spark/README.md)
- [Producer instructions](spark/app/producer/README.md)
- [Sample data notes](spark/app/data/README.md)
- [Airflow setup](airflow/README.md)
- [Docker setup](docker/README.md)
- [Power BI dashboard](spark/powerbi/README.md)

---

## Engineering concepts demonstrated

- Event-driven ingestion with Kafka
- Producer/consumer separation
- Spark Structured Streaming
- Bronze, Silver, and Gold lakehouse-style layers
- Schema-based JSON parsing
- Data-quality validation and quarantine
- Exact-row deduplication
- Batch transformations and analytical aggregations
- Checkpointing
- Gold-to-Silver metric reconciliation
- Parquet storage and CSV reporting exports
- Dockerized Spark execution
- Airflow batch orchestration
- Power BI reporting

---

## Current scope and operational notes

This repository is a local engineering demonstration rather than a production deployment. The current setup uses a single Kafka broker with plaintext listeners, local filesystem paths, and batch outputs that are overwritten by processing jobs. Production deployment would require additional work around authentication, secrets, durable/shared storage, schema evolution, monitoring, automated testing, and deployment controls.

Runtime folders such as Bronze, Silver, Gold, Quarantine, and checkpoints may be generated locally and are not all represented in the source tree. Treat application code and `spark/config/settings.py` as authoritative for configured runtime paths.

---

## Author

**Sivakumar Dayalan**

Senior Data Engineer

```text
Data Engineering | Apache Spark | PySpark | Scala | Kafka
AWS | Airflow | Databricks | SQL | Python | Data Quality
```
