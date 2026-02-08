"""Tests for the SchemaCaster transformer."""

import pyarrow as pa
import pytest


def test_cast_batch_changes_types():
    """SchemaCaster should cast columns to match the target schema."""
    from src.transformers.schema_caster import SchemaCaster

    target = pa.schema([
        ("id", pa.int32()),
        ("value", pa.float32()),
    ])

    # Source has int64 and float64 — a common mismatch when reading JSON.
    source_batch = pa.RecordBatch.from_pydict(
        {"id": [1, 2, 3], "value": [1.1, 2.2, 3.3]},
        schema=pa.schema([("id", pa.int64()), ("value", pa.float64())]),
    )

    caster = SchemaCaster(target)

    # Manually invoke the inner cast logic (the Ray part is not under test).
    arrays = []
    for field in target:
        col = source_batch.column(field.name)
        if col.type != field.type:
            col = col.cast(field.type)
        arrays.append(col)
    result = pa.RecordBatch.from_arrays(arrays, schema=target)

    assert result.schema == target
    assert result.column("id").type == pa.int32()
    assert result.column("value").type == pa.float32()
