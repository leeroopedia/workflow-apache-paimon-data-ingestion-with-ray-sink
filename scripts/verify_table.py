#!/usr/bin/env python3
"""
Read and inspect a Paimon table after ingestion.

A lightweight utility for spot-checking ingested data without re-running the
full pipeline.

Usage:
    python scripts/verify_table.py --config config/pipeline_config.yaml
    python scripts/verify_table.py --warehouse /tmp/paimon_warehouse --table default.ingestion_demo
    python scripts/verify_table.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

import yaml

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_PROJECT_ROOT))

from src.validators.ingestion_validator import IngestionValidator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--config", default=None, help="Path to pipeline YAML config")
    parser.add_argument("--warehouse", default=None, help="Paimon warehouse path")
    parser.add_argument("--table", default=None, help="Fully-qualified table name (db.table)")
    parser.add_argument("--rows", type=int, default=10, help="Number of sample rows to display")
    args = parser.parse_args()

    if args.config:
        with open(args.config) as fh:
            raw = yaml.safe_load(fh)
        warehouse = raw.get("catalog", {}).get("warehouse", "/tmp/paimon_warehouse")
        table_name = raw.get("table", {}).get("name", "default.ingestion_demo")
    else:
        warehouse = args.warehouse or "/tmp/paimon_warehouse"
        table_name = args.table or "default.ingestion_demo"

    from pypaimon import CatalogFactory

    catalog = CatalogFactory.create({"metastore": "filesystem", "warehouse": warehouse})
    table = catalog.get_table(table_name)

    validator = IngestionValidator(table)
    df = validator.read_as_pandas()

    print(f"\nTable: {table_name}")
    print(f"Rows : {len(df)}")
    print(f"Cols : {list(df.columns)}\n")
    print(df.head(args.rows).to_string(index=False))


if __name__ == "__main__":
    main()
