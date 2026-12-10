# Documentation

Start with the [repository README](../README.md) for prerequisites, setup, the current repository structure, and the end-to-end run sequence.

## Project documentation

| Document | Covers |
|---|---|
| [Architecture](ARCHITECTURE.md) | Components, data flow, schemas, layer outputs, quality rules, entry points, and runtime paths |
| [Data deduplication](DATA_DEDUPLICATION.md) | Exact-row deduplication semantics, examples, and limitations |
| [Troubleshooting](TROUBLESHOOTING.md) | Local startup, Spark/Kafka, paths, Airflow, and Docker issues |

## Component guides

- [Spark jobs and application layout](../spark/README.md)
- [Kafka producer](../spark/app/producer/README.md)
- [Sample and raw data directory](../spark/app/data/README.md)
- [Airflow orchestration](../airflow/README.md)
- [Docker resources](../docker/README.md)
- [Power BI dashboard](../spark/powerbi/README.md)
- [Dashboard documentation placeholder](../dashboard/README.md)
- [Repository image assets](../images/README.md)

Runtime paths, generated outputs, and sample record counts can vary with local data. Treat application code and configuration as authoritative if documentation and implementation differ, and update the relevant guide when a mismatch is found.
