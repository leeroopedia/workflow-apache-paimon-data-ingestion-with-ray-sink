"""Cast a Ray Dataset's columns to match a Paimon table schema.

When ingesting loosely-typed data (e.g. JSON) into a strongly-typed Paimon
table, column types often need adjustment — for example, JSON integers are
read as int64 while the table may expect int32, or timestamps arrive as
strings.  This module builds a ``map_batches`` transformation that aligns
every column with the target PyArrow schema.
"""

import logging
from typing import List

import pyarrow as pa
import ray.data

logger = logging.getLogger(__name__)


class SchemaCaster:
    """Align a Ray Dataset's schema with a target PyArrow schema.

    Args:
        target_schema: The PyArrow schema that the output must conform to.
    """

    def __init__(self, target_schema: pa.Schema) -> None:
        self.target_schema = target_schema

    def transform(self, dataset: ray.data.Dataset) -> ray.data.Dataset:
        """Apply the schema-casting transformation to *dataset*.

        Returns:
            A new ``ray.data.Dataset`` whose batches match *target_schema*.
        """
        target = self.target_schema

        logger.info("Applying schema alignment to match %d target columns", len(target))

        def _cast_batch(batch: pa.RecordBatch) -> pa.Table:
            arrays = []
            for field in target:
                col = batch.column(field.name)
                # Ray may produce ChunkedArrays — flatten first.
                if isinstance(col, pa.ChunkedArray):
                    col = col.combine_chunks()
                if col.type != field.type:
                    col = col.cast(field.type)
                arrays.append(col)
            record_batch = pa.RecordBatch.from_arrays(arrays, schema=target)
            return pa.Table.from_batches([record_batch])

        return dataset.map_batches(_cast_batch, batch_format="pyarrow")
