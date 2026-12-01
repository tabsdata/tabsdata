#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import polars as pl
import pyarrow as pa
import pytest

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _types
from tabsdatak.conn.redshift.error import (
    RedshiftErrorCode,
    RedshiftRuntimeException,
)

pytestmark = pytest.mark.redshift

_FRAME = pl.DataFrame({
    "i8": pl.Series([1], dtype=pl.Int8),
    "i16": pl.Series([1], dtype=pl.Int16),
    "i32": pl.Series([1], dtype=pl.Int32),
    "i64": pl.Series([1], dtype=pl.Int64),
    "u8": pl.Series([1], dtype=pl.UInt8),
    "u16": pl.Series([1], dtype=pl.UInt16),
    "u32": pl.Series([1], dtype=pl.UInt32),
    "u64": pl.Series([1], dtype=pl.UInt64),
    "f32": pl.Series([1.0], dtype=pl.Float32),
    "f64": pl.Series([1.0], dtype=pl.Float64),
    "dec": pl.Series([Decimal("1.50")], dtype=pl.Decimal(10, 2)),
    "text": ["a"],
    "cat": pl.Series(["a"], dtype=pl.Categorical),
    "bytes": [b"a"],
    "flag": [True],
    "day": [dt.date(2026, 1, 2)],
    "ns": pl.Series([dt.datetime(2026, 1, 2)], dtype=pl.Datetime("ns")),
    "ms": pl.Series([dt.datetime(2026, 1, 2)], dtype=pl.Datetime("ms")),
    "tz": pl.Series([dt.datetime(2026, 1, 2)], dtype=pl.Datetime("ns", "UTC")),
    "time": [dt.time(9, 30, 15)],
    "span": [dt.timedelta(seconds=2)],
    "nothing": [None],
    "items": [[1, 2]],
    "record": [{"a": 1}],
})

_EXPECTED = {
    "i8": "SMALLINT",
    "i16": "SMALLINT",
    "i32": "INTEGER",
    "i64": "BIGINT",
    "u8": "SMALLINT",
    "u16": "INTEGER",
    "u32": "BIGINT",
    "u64": "DECIMAL(20,0)",
    "f32": "REAL",
    "f64": "DOUBLE PRECISION",
    "dec": "DECIMAL(10,2)",
    "text": "VARCHAR(65535)",
    "cat": "VARCHAR(65535)",
    "bytes": "VARBYTE(16777216)",
    "flag": "BOOLEAN",
    "day": "DATE",
    "ns": "TIMESTAMP",
    "ms": "TIMESTAMP",
    "tz": "TIMESTAMPTZ",
    "time": "TIMESTAMP",
    "span": "BIGINT",
    "nothing": "VARCHAR(65535)",
    "items": "SUPER",
    "record": "SUPER",
}


def _columns(frame: pl.DataFrame, fold=str.lower) -> dict[str, str]:
    adapted = _types.adapted(frame.lazy())
    return dict(_types.batch_columns(_types.arrow_schema(adapted), "t", fold))


def test_every_polars_type_lands_in_a_redshift_type():
    assert _columns(_FRAME) == _EXPECTED


def test_the_adapted_values_are_the_ones_given():
    row = _types.adapted(_FRAME.lazy()).collect().row(0, named=True)
    assert row["u64"] == Decimal(1)
    assert row["span"] == 2_000_000
    assert row["cat"] == "a"
    assert row["ns"] == dt.datetime(2026, 1, 2)
    assert row["time"] == dt.datetime(1970, 1, 1, 9, 30, 15)


def test_a_frame_needing_no_cast_is_left_as_it_is():
    frame = pl.LazyFrame({"a": [1], "b": ["x"]})
    assert _types.adapted(frame) is frame


def test_parquet_is_written_without_nanoseconds():
    schema = _types.arrow_schema(_types.adapted(_FRAME.lazy()))
    assert schema.field("time").type == pa.timestamp("us")
    assert schema.field("ns").type == pa.timestamp("us")
    assert schema.field("tz").type == pa.timestamp("us", tz="UTC")


def test_columns_differing_only_in_case_are_refused():
    with pytest.raises(RedshiftRuntimeException) as raised:
        _columns(pl.DataFrame({"Id": [1], "ID": [2]}))
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_24


def test_a_session_that_keeps_case_takes_them_as_two_columns():
    assert list(_columns(pl.DataFrame({"Id": [1], "ID": [2]}), fold=str)) == [
        "Id",
        "ID",
    ]


def test_a_type_with_no_redshift_type_is_refused():
    schema = pa.schema([("wide", pa.decimal256(50, 0))])
    with pytest.raises(RedshiftRuntimeException) as raised:
        _types.batch_columns(schema, "t", str.lower)
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_23


@pytest.mark.parametrize(
    "row,expected",
    [
        (("integer", None, 32, 0), "INTEGER"),
        (("character varying", 256, None, None), "VARCHAR(256)"),
        (("character", 3, None, None), "CHAR(3)"),
        (("binary varying", 64000, None, None), "VARBYTE(64000)"),
        (("binary varying", None, None, None), "VARBYTE"),
        (("numeric", None, 18, 4), "DECIMAL(18,4)"),
        (("double precision", None, 53, None), "DOUBLE PRECISION"),
        (("timestamp without time zone", None, None, None), "TIMESTAMP"),
        (("timestamp with time zone", None, None, None), "TIMESTAMPTZ"),
        (("time without time zone", None, None, None), "TIME"),
        (("super", None, None, None), "SUPER"),
        (("geometry", None, None, None), "GEOMETRY"),
    ],
)
def test_a_catalog_row_reads_as_the_type_a_batch_would_have(row, expected):
    assert _types.stored_type(*row) == expected


@pytest.mark.parametrize(
    "stored,batch",
    [
        ("BIGINT", "BIGINT"),
        ("BIGINT", "INTEGER"),
        ("INTEGER", "SMALLINT"),
        ("DECIMAL(19,0)", "BIGINT"),
        ("DECIMAL(12,2)", "INTEGER"),
        ("DECIMAL(12,4)", "DECIMAL(10,2)"),
        ("DOUBLE PRECISION", "REAL"),
        ("VARCHAR(65535)", "VARCHAR(65535)"),
        ("VARBYTE", "VARBYTE(16777216)"),
    ],
)
def test_a_column_holds_any_value_of_a_narrower_type(stored, batch):
    assert _types.holds(stored, batch)


@pytest.mark.parametrize(
    "stored,batch",
    [
        ("INTEGER", "BIGINT"),
        ("DECIMAL(18,0)", "BIGINT"),
        ("DECIMAL(10,2)", "DECIMAL(10,4)"),
        ("REAL", "DOUBLE PRECISION"),
        ("VARCHAR(256)", "VARCHAR(65535)"),
        ("TIMESTAMP", "TIMESTAMPTZ"),
        ("BIGINT", "VARCHAR(65535)"),
    ],
)
def test_a_column_does_not_hold_every_value_of_a_wider_type(stored, batch):
    assert not _types.holds(stored, batch)


def test_a_whole_number_column_holds_the_values_in_its_range():
    holds = _types.holder("SMALLINT", "BIGINT")
    assert holds(-32768) and holds(32767)
    assert not holds(32768) and not holds(-32769)


def test_a_decimal_column_holds_the_values_within_its_whole_digits():
    holds = _types.holder("DECIMAL(5,2)", "DECIMAL(38,2)")
    assert holds(Decimal("999.99")) and holds(Decimal("-999.99"))
    assert not holds(Decimal("1000.00"))
    assert _types.holder("DECIMAL(5,0)", "BIGINT")(99999)


@pytest.mark.parametrize(
    "stored,batch",
    [
        ("DECIMAL(10,2)", "DECIMAL(10,4)"),
        ("INTEGER", "DECIMAL(10,0)"),
        ("REAL", "DOUBLE PRECISION"),
        ("VARCHAR(10)", "BIGINT"),
    ],
)
def test_no_value_is_checked_for_a_pair_that_is_not_numbers_of_a_kind(stored, batch):
    assert _types.holder(stored, batch) is None


@pytest.mark.parametrize(
    "stored,batch,length",
    [
        ("VARCHAR(256)", "VARCHAR(65535)", 256),
        ("CHAR(3)", "VARCHAR(65535)", 3),
        ("VARBYTE(64000)", "VARBYTE(16777216)", 64000),
        ("VARCHAR(256)", "VARBYTE(16777216)", None),
        ("BIGINT", "VARCHAR(65535)", None),
    ],
)
def test_text_and_bytes_are_measured_against_the_column(stored, batch, length):
    assert _types.length_of(stored, batch) == length


def test_only_a_varchar_is_lengthened():
    assert _types.can_widen("VARCHAR(256)", "VARCHAR(65535)")
    assert not _types.can_widen("VARCHAR(65535)", "VARCHAR(256)")
    assert not _types.can_widen("CHAR(3)", "CHAR(10)")
    assert not _types.can_widen("INTEGER", "BIGINT")
    assert not _types.can_widen("CHAR(3)", "VARCHAR(10)")


def test_a_base_is_the_type_without_its_parameters():
    assert _types.same_base("VARCHAR(256)", "VARCHAR(65535)")
    assert _types.same_base("DECIMAL(10,2)", "DECIMAL(18,4)")
    assert not _types.same_base("CHAR(3)", "VARCHAR(3)")
