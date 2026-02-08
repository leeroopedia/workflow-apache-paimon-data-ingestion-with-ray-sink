"""Tests for the table_manager helper utilities."""

import pyarrow as pa
import pytest

from src.loaders.table_manager import _resolve_pa_type


def test_resolve_basic_types():
    assert _resolve_pa_type("int64") == pa.int64()
    assert _resolve_pa_type("float64") == pa.float64()
    assert _resolve_pa_type("string") == pa.string()
    assert _resolve_pa_type("bool") == pa.bool_()


def test_resolve_timestamp():
    assert _resolve_pa_type("timestamp[s]") == pa.timestamp("s")
    assert _resolve_pa_type("timestamp[ms]") == pa.timestamp("ms")
    assert _resolve_pa_type("timestamp[us]") == pa.timestamp("us")


def test_resolve_unknown_type_raises():
    with pytest.raises(ValueError, match="Unsupported column type"):
        _resolve_pa_type("unknown_type")
