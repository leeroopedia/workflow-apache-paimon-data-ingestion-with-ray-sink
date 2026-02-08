"""Read external data sources into Ray Datasets.

Wraps Ray Data's read APIs (read_json, read_csv, read_parquet) behind a
unified interface so the rest of the pipeline does not need to know the
source format.
"""

import logging
from typing import Optional

import ray.data

logger = logging.getLogger(__name__)

# Mapping from user-facing format names to Ray Data reader functions.
_FORMAT_READERS = {
    "jsonl": ray.data.read_json,
    "json": ray.data.read_json,
    "csv": ray.data.read_csv,
    "parquet": ray.data.read_parquet,
}


class RaySourceReader:
    """Read external files into a :class:`ray.data.Dataset`.

    Args:
        path: File or directory path to read.
        fmt: Source format — ``"jsonl"``, ``"csv"``, or ``"parquet"``.
        concurrency: Number of parallel Ray read tasks.
    """

    def __init__(self, path: str, fmt: str = "jsonl", concurrency: int = 2) -> None:
        self.path = path
        self.fmt = fmt.lower()
        self.concurrency = concurrency

        if self.fmt not in _FORMAT_READERS:
            raise ValueError(
                f"Unsupported source format '{self.fmt}'. "
                f"Choose from: {sorted(_FORMAT_READERS)}"
            )

    def read(self) -> ray.data.Dataset:
        """Read the source data and return a Ray Dataset.

        Returns:
            A ``ray.data.Dataset`` containing the source rows.
        """
        reader_fn = _FORMAT_READERS[self.fmt]
        logger.info("Reading %s data from: %s (concurrency=%d)", self.fmt, self.path, self.concurrency)

        dataset = reader_fn(self.path, concurrency=self.concurrency)

        count = dataset.count()
        logger.info("Read %d rows from source", count)
        logger.info("Source schema: %s", dataset.schema())
        return dataset
