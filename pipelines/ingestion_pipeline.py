"""End-to-end ingestion pipeline orchestration.

Ties together the five workflow steps:

1. Ray cluster initialisation and source-data reading.
2. Paimon catalog and target-table preparation.
3. Schema alignment and type casting.
4. Distributed write via Ray Sink.
5. Post-ingestion verification.

This module is framework-agnostic — it only depends on the project's own
``src`` packages and ``pypaimon``.
"""

import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import ray

from src.extractors.ray_source_reader import RaySourceReader
from src.loaders.paimon_ray_writer import PaimonRayWriter
from src.loaders.table_manager import PaimonTableManager
from src.transformers.schema_caster import SchemaCaster
from src.validators.ingestion_validator import IngestionValidator

logger = logging.getLogger(__name__)


@dataclass
class PipelineConfig:
    """Flat configuration consumed by :class:`IngestionPipeline`."""

    # Source
    source_path: str = "data/sample/data.jsonl"
    source_format: str = "jsonl"
    read_concurrency: int = 2

    # Catalog
    catalog_options: Dict[str, Any] = field(default_factory=lambda: {
        "metastore": "filesystem",
        "warehouse": "/tmp/paimon_warehouse",
    })

    # Table
    table_name: str = "default.ingestion_demo"
    table_columns: List[Dict[str, str]] = field(default_factory=lambda: [
        {"name": "id", "type": "int64"},
        {"name": "name", "type": "string"},
        {"name": "category", "type": "string"},
        {"name": "value", "type": "float64"},
        {"name": "score", "type": "int64"},
        {"name": "timestamp", "type": "timestamp[s]"},
    ])
    primary_keys: Optional[List[str]] = field(default_factory=lambda: ["id"])
    bucket_count: int = 4

    # Ray
    ray_num_cpus: Optional[int] = 4
    ray_ignore_reinit: bool = True

    # Write
    write_concurrency: Optional[int] = 2
    write_num_cpus_per_task: int = 1
    write_overwrite: bool = False


class IngestionPipeline:
    """Orchestrate the full ingestion workflow.

    Args:
        config: A :class:`PipelineConfig` with all tunables.
    """

    def __init__(self, config: PipelineConfig) -> None:
        self.config = config

    def run(self) -> None:
        """Execute all five pipeline steps in sequence."""
        cfg = self.config

        # ── Step 1: Ray cluster + source data ──────────────────────────
        logger.info("Step 1/5: Initialising Ray and reading source data")
        ray.init(ignore_reinit_error=cfg.ray_ignore_reinit, num_cpus=cfg.ray_num_cpus)

        reader = RaySourceReader(
            path=cfg.source_path,
            fmt=cfg.source_format,
            concurrency=cfg.read_concurrency,
        )
        dataset = reader.read()
        source_count = dataset.count()

        # ── Step 2: Paimon catalog + table ─────────────────────────────
        logger.info("Step 2/5: Preparing Paimon catalog and target table")
        table_mgr = PaimonTableManager(cfg.catalog_options)
        table = table_mgr.create_table(
            table_name=cfg.table_name,
            columns=cfg.table_columns,
            primary_keys=cfg.primary_keys,
            bucket_count=cfg.bucket_count,
        )

        # ── Step 3: Schema alignment ──────────────────────────────────
        logger.info("Step 3/5: Aligning source schema to target table schema")
        from pypaimon.schema.data_types import PyarrowFieldParser

        target_pa_schema = PyarrowFieldParser.from_paimon_schema(table.table_schema.fields)
        caster = SchemaCaster(target_pa_schema)
        dataset = caster.transform(dataset)

        # ── Step 4: Distributed write ─────────────────────────────────
        logger.info("Step 4/5: Writing data to Paimon via Ray Sink")
        writer = PaimonRayWriter(table)
        writer.write(
            dataset,
            overwrite=cfg.write_overwrite,
            concurrency=cfg.write_concurrency,
            num_cpus_per_task=cfg.write_num_cpus_per_task,
        )

        # ── Step 5: Verification ──────────────────────────────────────
        logger.info("Step 5/5: Verifying ingested data")
        validator = IngestionValidator(table)
        df = validator.validate(expected_count=source_count)

        logger.info(
            "Pipeline complete — %d rows ingested into '%s'",
            len(df),
            cfg.table_name,
        )
