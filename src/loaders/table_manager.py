"""Create and manage Paimon catalog, databases, and tables.

Handles the boilerplate of initialising a Paimon catalog, ensuring a database
exists, defining a table schema from a YAML-style config, and creating the
target table.
"""

import logging
from typing import Any, Dict, List, Optional

import pyarrow as pa

logger = logging.getLogger(__name__)

# Mapping from short config names to PyArrow type constructors.
_PA_TYPE_MAP = {
    "int8": pa.int8,
    "int16": pa.int16,
    "int32": pa.int32,
    "int64": pa.int64,
    "float16": pa.float16,
    "float32": pa.float32,
    "float64": pa.float64,
    "string": pa.string,
    "bool": pa.bool_,
    "date32": pa.date32,
    "binary": pa.binary,
}


def _resolve_pa_type(type_str: str) -> pa.DataType:
    """Convert a type string like ``"int64"`` or ``"timestamp[s]"`` to a PyArrow type."""
    if type_str in _PA_TYPE_MAP:
        return _PA_TYPE_MAP[type_str]()

    # Handle parameterised timestamps, e.g. "timestamp[s]", "timestamp[ms]"
    if type_str.startswith("timestamp"):
        unit = "s"
        if "[" in type_str:
            unit = type_str.split("[")[1].rstrip("]")
        return pa.timestamp(unit)

    raise ValueError(f"Unsupported column type '{type_str}'. Available: {sorted(_PA_TYPE_MAP)} + timestamp[s|ms|us|ns]")


class PaimonTableManager:
    """Manage Paimon catalog and table lifecycle.

    Args:
        catalog_options: Dictionary passed to ``CatalogFactory.create()``.
    """

    def __init__(self, catalog_options: Dict[str, Any]) -> None:
        from pypaimon import CatalogFactory

        self.catalog = CatalogFactory.create(catalog_options)
        logger.info("Catalog initialised (metastore=%s)", catalog_options.get("metastore", "filesystem"))

    def ensure_database(self, db_name: str) -> None:
        """Create the database if it does not already exist."""
        self.catalog.create_database(db_name, ignore_if_exists=True)
        logger.info("Database '%s' ready", db_name)

    def create_table(
        self,
        table_name: str,
        columns: List[Dict[str, str]],
        primary_keys: Optional[List[str]] = None,
        bucket_count: int = 4,
    ) -> Any:
        """Create or get a Paimon table.

        Args:
            table_name: Fully-qualified name (``db.table``).
            columns: List of ``{"name": ..., "type": ...}`` dicts.
            primary_keys: Optional list of primary-key column names.
            bucket_count: Number of buckets for write parallelism.

        Returns:
            A Paimon ``Table`` object.
        """
        from pypaimon import Schema

        db_name = table_name.split(".")[0]
        self.ensure_database(db_name)

        pa_fields = [(col["name"], _resolve_pa_type(col["type"])) for col in columns]
        pa_schema = pa.schema(pa_fields)

        options: Dict[str, str] = {"bucket": str(bucket_count)}

        schema = Schema.from_pyarrow_schema(
            pa_schema,
            primary_keys=primary_keys or None,
            options=options,
        )
        self.catalog.create_table(table_name, schema, ignore_if_exists=True)
        table = self.catalog.get_table(table_name)
        logger.info("Table '%s' ready (buckets=%d, pk=%s)", table_name, bucket_count, primary_keys or [])
        return table
