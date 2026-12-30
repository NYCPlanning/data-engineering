"""Postgres column types as Arrow fields (dcpy.utils.postgres_parquet). Streaming a real
query is covered against Postgres in the integration tests' export."""

import pyarrow as pa
import pytest

from dcpy.utils.postgres_parquet import WIDTH, _field


def _typmod_numeric(precision: int, scale: int) -> int:
    return ((precision << 16) | scale) + 4


@pytest.mark.parametrize(
    "typname, typmod, type_, width",
    [
        ("int2", -1, pa.int16(), None),
        ("int4", -1, pa.int32(), None),
        ("int8", -1, pa.int64(), None),
        ("float8", -1, pa.float64(), None),
        ("numeric", _typmod_numeric(19, 7), pa.decimal128(19, 7), None),
        ("numeric", _typmod_numeric(10, 0), pa.decimal128(10, 0), b"10"),
        ("numeric", -1, pa.float64(), None),
        ("varchar", 39 + 4, pa.string(), b"39"),
        ("bpchar", 1 + 4, pa.string(), b"1"),
        ("varchar", -1, pa.string(), None),
        ("text", -1, pa.string(), None),
        ("bool", -1, pa.bool_(), None),
        ("date", -1, pa.date32(), None),
        ("jsonb", -1, pa.string(), None),
    ],
)
def test_field(typname, typmod, type_, width):
    field = _field("c", typname, typmod, not_null=False)
    assert field.type == type_
    assert (field.metadata or {}).get(WIDTH) == width
    assert field.nullable


def test_not_null():
    assert not _field("c", "int4", -1, not_null=True).nullable
