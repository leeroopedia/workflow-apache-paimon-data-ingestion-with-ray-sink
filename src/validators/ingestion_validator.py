"""Verify data written to a Paimon table after ingestion.

Reads the table back via the standard Paimon read path and performs basic
sanity checks: row count comparison, schema verification, and a sample
preview.
"""

import logging
from typing import Any, Optional

import pandas as pd

logger = logging.getLogger(__name__)


class IngestionValidator:
    """Validate ingested data by reading the target Paimon table.

    Args:
        table: A Paimon ``Table`` object to read from.
    """

    def __init__(self, table: Any) -> None:
        self.table = table

    def read_as_pandas(self) -> pd.DataFrame:
        """Read the entire table into a pandas DataFrame.

        Returns:
            A ``pandas.DataFrame`` with all rows currently in the table.
        """
        read_builder = self.table.new_read_builder()
        table_read = read_builder.new_read()
        table_scan = read_builder.new_scan()
        splits = table_scan.plan().splits()

        df = table_read.to_pandas(splits)
        logger.info("Read %d rows from table for verification", len(df))
        return df

    def validate(self, expected_count: Optional[int] = None) -> pd.DataFrame:
        """Run validation checks and return the result DataFrame.

        Args:
            expected_count: If provided, assert that the row count matches.

        Returns:
            The full table as a ``pandas.DataFrame``.

        Raises:
            ValueError: If expected_count is set and does not match.
        """
        df = self.read_as_pandas()

        logger.info("Table row count: %d", len(df))
        logger.info("Table columns: %s", list(df.columns))
        logger.info("Column dtypes:\n%s", df.dtypes.to_string())
        logger.info("Sample rows:\n%s", df.head().to_string())

        if expected_count is not None and len(df) != expected_count:
            raise ValueError(
                f"Row count mismatch: expected {expected_count}, got {len(df)}. "
                "If the table has primary keys, deduplication may reduce the count."
            )

        return df
