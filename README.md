# Apache Paimon Data Ingestion with Ray Sink

> Ingest external data (JSON, CSV, Parquet) into Apache Paimon data-lake tables using Ray Data for distributed, parallel writes with automatic schema casting and atomic commits.

## Overview

### What is this?

A ready-to-run data ingestion pipeline that reads files from external sources, aligns their schema to a target Paimon table, and writes them in parallel using Ray Data's distributed Datasink API. The entire write is committed atomically so readers never see partial data.

### Why use this?

Loading external data into a data lake typically requires writing custom ETL code that handles schema mismatches, parallel writes, and transactional commits. This pipeline solves all three problems out of the box:

- **Schema alignment** — JSON and CSV files are loosely typed. The pipeline automatically casts columns (e.g. `int64` to `int32`, strings to timestamps) to match the Paimon table schema.
- **Distributed writes** — Ray Data distributes write tasks across workers, each writing to its assigned partitions and buckets independently.
- **Atomic commits** — The Ray Sink integration commits all written files in a single atomic operation via Paimon's snapshot mechanism.

### When to use this?

Use this pipeline when you need to bulk-load external files into Paimon tables with parallel processing. It is the recommended approach for ETL jobs that move data from files, APIs, or databases into a Paimon-based data lake.

**Example use cases:**

- Ingesting daily JSON Lines log dumps into a partitioned Paimon table
- Loading CSV exports from external systems into the data lake for analytics
- Backfilling historical Parquet files into Paimon with deduplication via primary keys

---

## Quick Start

### Prerequisites

- Python 3.10+
- Apache Paimon Python SDK (`pypaimon >= 0.2`)
- Ray with Data support (`ray[data] >= 2.10`)
- PyArrow (`pyarrow >= 12.0`)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-apache-paimon-data-ingestion-with-ray-sink.git
cd workflow-apache-paimon-data-ingestion-with-ray-sink
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run with default config and bundled sample data (100 JSON rows)
python scripts/run_pipeline.py

# Run with a custom config file
python scripts/run_pipeline.py --config config/pipeline_config.yaml

# Override source data path
python scripts/run_pipeline.py --source-path /path/to/my/data.jsonl

# Verify the ingested data
python scripts/verify_table.py --config config/pipeline_config.yaml
```

---

## Project Structure

```
workflow-apache-paimon-data-ingestion-with-ray-sink/
├── README.md
├── requirements.txt
├── config/
│   └── pipeline_config.yaml      # All pipeline settings (source, catalog, table, Ray, write)
├── src/
│   ├── extractors/
│   │   └── ray_source_reader.py   # Step 1 — Read JSON/CSV/Parquet via Ray Data
│   ├── transformers/
│   │   └── schema_caster.py       # Step 3 — Cast columns to match target Paimon schema
│   ├── loaders/
│   │   ├── table_manager.py       # Step 2 — Create Paimon catalog, database, and table
│   │   └── paimon_ray_writer.py   # Step 4 — Distributed write via Ray Sink
│   └── validators/
│       └── ingestion_validator.py # Step 5 — Read-back verification
├── pipelines/
│   └── ingestion_pipeline.py      # Orchestrates all five steps end-to-end
├── scripts/
│   ├── run_pipeline.py            # CLI entry point (--config, --source-path, etc.)
│   └── verify_table.py            # Standalone table inspection utility
├── data/
│   └── sample/
│       └── data.jsonl             # 100-row sample dataset for testing
├── tests/
│   ├── test_schema_caster.py
│   └── test_table_manager.py
└── .gitignore
```

**Why this structure?** The pipeline follows an ETL (Extract-Transform-Load) layout where each concern lives in its own sub-package under `src/`. The `extractors`, `transformers`, `loaders`, and `validators` directories map directly to the workflow's five execution steps, making it straightforward to extend any single stage without touching the others.

---

## Configuration

All settings live in `config/pipeline_config.yaml`. CLI flags override config values.

### Key Parameters

| Parameter | Config Path | Description | Default |
|-----------|-------------|-------------|---------|
| Source path | `source.path` | File or directory to ingest | `data/sample/data.jsonl` |
| Source format | `source.format` | `jsonl`, `csv`, or `parquet` | `jsonl` |
| Read concurrency | `source.read_concurrency` | Parallel Ray read tasks | `2` |
| Catalog type | `catalog.metastore` | `filesystem` or `rest` | `filesystem` |
| Warehouse path | `catalog.warehouse` | Root storage directory | `/tmp/paimon_warehouse` |
| Table name | `table.name` | `<database>.<table>` | `default.ingestion_demo` |
| Primary keys | `table.primary_keys` | Deduplication columns (or empty) | `["id"]` |
| Bucket count | `table.bucket_count` | Write parallelism buckets | `4` |
| Write concurrency | `write.concurrency` | Parallel Ray write tasks | `2` |
| Overwrite | `write.overwrite` | Replace existing data | `false` |

### REST Catalog Example

To use a Paimon REST catalog instead of the filesystem:

```yaml
catalog:
  metastore: "rest"
  uri: "http://localhost:8080"
  warehouse: "warehouse"
  token_provider: "bear"
  token: "my-secret-token"
```

---

## Detailed Usage

### Step-by-Step Guide

The pipeline executes five steps in sequence:

1. **Ray Cluster & Source Read** — Initialises a local Ray cluster and reads the source file(s) into a distributed `ray.data.Dataset`.
2. **Table Preparation** — Creates the Paimon catalog, database, and table if they don't already exist. The table schema is derived from the config.
3. **Schema Alignment** — Uses `PyarrowFieldParser.from_paimon_schema()` to obtain the exact target schema, then applies a `map_batches` transformation that casts every column to match (e.g. `int64` → `int32`, `string` → `timestamp`).
4. **Distributed Write** — Calls `table_write.write_ray()`, which creates a `PaimonDatasink` and distributes the write across Ray workers. Each worker writes to its assigned partitions and buckets independently. On completion, `PaimonDatasink.on_write_complete()` commits all files atomically.
5. **Verification** — Reads the table back via `table_read.to_pandas()` and checks the row count against the source.

### Advanced Options

```bash
# Overwrite existing table data
python scripts/run_pipeline.py --overwrite

# Write to a different table
python scripts/run_pipeline.py --table-name analytics.events

# Inspect a table without running the pipeline
python scripts/verify_table.py --warehouse /tmp/paimon_warehouse --table default.ingestion_demo --rows 20
```

### Programmatic Usage

```python
from pipelines.ingestion_pipeline import IngestionPipeline, PipelineConfig

config = PipelineConfig(
    source_path="s3://my-bucket/events/*.jsonl",
    source_format="jsonl",
    catalog_options={"metastore": "filesystem", "warehouse": "/data/warehouse"},
    table_name="events.raw_logs",
    primary_keys=["event_id"],
    bucket_count=8,
    write_concurrency=4,
)

pipeline = IngestionPipeline(config)
pipeline.run()
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/
```

### Code Style

The project uses standard Python conventions with type hints on all public function signatures. Code is formatted with the default settings of any common formatter (black, ruff).

---

## References

- [Apache Paimon Documentation](https://paimon.apache.org)
- [Apache Paimon Python SDK (pypaimon)](https://github.com/apache/paimon-python)
- [Ray Data Documentation](https://docs.ray.io/en/latest/data/data.html)
- [Ray Data Datasink API](https://docs.ray.io/en/latest/data/api/doc/ray.data.Dataset.write_datasink.html)

---

## License

This project is provided under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
