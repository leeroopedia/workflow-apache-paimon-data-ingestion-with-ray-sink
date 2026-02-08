#!/usr/bin/env python3
"""
Run the Paimon Data Ingestion pipeline with Ray Sink.

Reads configuration from a YAML file (default: config/pipeline_config.yaml),
initialises a Ray cluster, ingests external data into a Paimon table, and
verifies the result.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --source-path data/sample/data.jsonl
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

import yaml

# Ensure the project root is on sys.path so ``src`` is importable.
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_PROJECT_ROOT))

from pipelines.ingestion_pipeline import IngestionPipeline, PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def _load_config(config_path: str) -> PipelineConfig:
    """Parse a YAML config file into a :class:`PipelineConfig`."""
    with open(config_path, "r") as fh:
        raw = yaml.safe_load(fh)

    source = raw.get("source", {})
    catalog_section = raw.get("catalog", {})
    table_section = raw.get("table", {})
    ray_section = raw.get("ray", {})
    write_section = raw.get("write", {})

    catalog_options = {"metastore": catalog_section.get("metastore", "filesystem")}
    if "warehouse" in catalog_section:
        catalog_options["warehouse"] = catalog_section["warehouse"]
    if "uri" in catalog_section:
        catalog_options["uri"] = catalog_section["uri"]
    if "token_provider" in catalog_section:
        catalog_options["token.provider"] = catalog_section["token_provider"]
    if "token" in catalog_section:
        catalog_options["token"] = catalog_section["token"]

    return PipelineConfig(
        source_path=source.get("path", "data/sample/data.jsonl"),
        source_format=source.get("format", "jsonl"),
        read_concurrency=source.get("read_concurrency", 2),
        catalog_options=catalog_options,
        table_name=table_section.get("name", "default.ingestion_demo"),
        table_columns=table_section.get("schema", []),
        primary_keys=table_section.get("primary_keys") or None,
        bucket_count=table_section.get("bucket_count", 4),
        ray_num_cpus=ray_section.get("num_cpus", 4),
        ray_ignore_reinit=ray_section.get("ignore_reinit_error", True),
        write_concurrency=write_section.get("concurrency", 2),
        write_num_cpus_per_task=write_section.get("num_cpus_per_task", 1),
        write_overwrite=write_section.get("overwrite", False),
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        default="config/pipeline_config.yaml",
        help="Path to the YAML configuration file (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--source-path",
        default=None,
        help="Override the source data path from the config file",
    )
    parser.add_argument(
        "--table-name",
        default=None,
        help="Override the target table name (e.g. 'mydb.mytable')",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        default=None,
        help="Overwrite existing table data instead of appending",
    )
    args = parser.parse_args()

    logger.info("Loading configuration from: %s", args.config)
    config = _load_config(args.config)

    # Apply CLI overrides.
    if args.source_path is not None:
        config.source_path = args.source_path
    if args.table_name is not None:
        config.table_name = args.table_name
    if args.overwrite is not None:
        config.write_overwrite = args.overwrite

    pipeline = IngestionPipeline(config)
    pipeline.run()

    logger.info("Done.")


if __name__ == "__main__":
    main()
