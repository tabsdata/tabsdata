#
# Copyright 2026 Tabsdata Inc.
#

"""Redshift's types: the one each column of a batch lands in, the spelling
of the one a table's column has, and whether one holds the other."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from tabsdatak.conn.redshift.error import RedshiftErrorCode

if TYPE_CHECKING:
    import polars as pl
    import pyarrow as pa

VARCHAR_MAX = 65535
VARBYTE_MAX = 16777216
DECIMAL_MAX = 38

TEXT = f"VARCHAR({VARCHAR_MAX})"
BYTES = f"VARBYTE({VARBYTE_MAX})"

EPOCH = dt.date(1970, 1, 1)

# A trx id is text, and this is the type a text column of a batch lands in,
# so a target that already has the column does not read as a retype of it.
WATERMARK_TYPE = TEXT

_INTEGER_BITS = {"SMALLINT": 16, "INTEGER": 32, "BIGINT": 64}
_INTEGER_DIGITS = {"SMALLINT": 5, "INTEGER": 10, "BIGINT": 19}
_LENGTHS = ("CHAR", "VARCHAR", "VARBYTE")

_TYPE = re.compile(r"^\s*([A-Za-z ]+?)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?\s*$")

# The names ``information_schema.columns`` reports a type under.
_STORED = {
    "smallint": "SMALLINT",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "real": "REAL",
    "double precision": "DOUBLE PRECISION",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp without time zone": "TIMESTAMP",
    "timestamp with time zone": "TIMESTAMPTZ",
    "time without time zone": "TIME",
    "time with time zone": "TIMETZ",
    "super": "SUPER",
}
_STORED_SIZED = {
    "character": "CHAR",
    "character varying": "VARCHAR",
    "binary varying": "VARBYTE",
}


# --- The batch -------------------------------------------------------


def adapted(frame: pl.LazyFrame) -> pl.LazyFrame:
    """``frame`` with every column of a type Redshift has no counterpart for
    cast to the nearest one it has: an unsigned integer to the next wider
    signed type, an ``Int8`` to an ``Int16``, a timestamp to microseconds, a
    duration to its count of microseconds, a time of day to a timestamp on
    1970-01-01, and a categorical, an enum or an all-null column to text.

    ``COPY`` refuses a parquet time of day, so it lands as a ``TIMESTAMP`` on
    the sentinel date 1970-01-01, the convention the other destinations
    without a time type follow."""
    import polars as pl

    casts = []
    for name, dtype in frame.collect_schema().items():
        if isinstance(dtype, pl.Duration):
            casts.append(pl.col(name).dt.total_microseconds().alias(name))
            continue
        if isinstance(dtype, pl.Time):
            casts.append(
                pl.lit(EPOCH).dt.combine(pl.col(name), time_unit="us").alias(name)
            )
            continue
        target = _adapted_dtype(dtype)
        if target != dtype:
            casts.append(pl.col(name).cast(target))
    return frame.with_columns(casts) if casts else frame


def _adapted_dtype(dtype: pl.DataType) -> pl.DataType:
    import polars as pl

    exact: dict[Any, Any] = {
        pl.Int8: pl.Int16,
        pl.UInt8: pl.Int16,
        pl.UInt16: pl.Int32,
        pl.UInt32: pl.Int64,
        pl.UInt64: pl.Decimal(20, 0),
        pl.Int128: pl.Decimal(DECIMAL_MAX, 0),
        pl.Null: pl.String,
    }
    for source, target in exact.items():
        if dtype == source:
            return target
    if isinstance(dtype, (pl.Categorical, pl.Enum)):
        return pl.String()
    if isinstance(dtype, pl.Datetime) and dtype.time_unit == "ns":
        return pl.Datetime("us", dtype.time_zone)
    return dtype


def arrow_schema(frame: pl.LazyFrame) -> pa.Schema:
    """The Arrow schema the parquet files of an :func:`adapted` ``frame`` are
    written with."""
    import polars as pl

    return pl.DataFrame(schema=frame.collect_schema()).to_arrow().schema


def redshift_type(arrow_type: pa.DataType) -> str | None:
    """The Redshift type a parquet column of ``arrow_type`` lands in, or
    ``None`` when there is none."""
    import pyarrow as pa

    types = pa.types
    if types.is_boolean(arrow_type):
        return "BOOLEAN"
    if types.is_int8(arrow_type) or types.is_int16(arrow_type):
        return "SMALLINT"
    if types.is_int32(arrow_type):
        return "INTEGER"
    if types.is_int64(arrow_type):
        return "BIGINT"
    if types.is_float16(arrow_type) or types.is_float32(arrow_type):
        return "REAL"
    if types.is_float64(arrow_type):
        return "DOUBLE PRECISION"
    if types.is_decimal(arrow_type):
        if arrow_type.precision > DECIMAL_MAX:
            return None
        return f"DECIMAL({arrow_type.precision},{arrow_type.scale})"
    if (
        types.is_string(arrow_type)
        or types.is_large_string(arrow_type)
        or types.is_string_view(arrow_type)
    ):
        return TEXT
    if (
        types.is_binary(arrow_type)
        or types.is_large_binary(arrow_type)
        or types.is_binary_view(arrow_type)
        or types.is_fixed_size_binary(arrow_type)
    ):
        return BYTES
    if types.is_date(arrow_type):
        return "DATE"
    if types.is_timestamp(arrow_type):
        return "TIMESTAMPTZ" if arrow_type.tz else "TIMESTAMP"
    if is_nested(arrow_type):
        return "SUPER"
    return None


def is_nested(arrow_type: pa.DataType) -> bool:
    import pyarrow as pa

    return pa.types.is_nested(arrow_type)


def batch_columns(
    schema: pa.Schema, table: str, fold: Callable[[str], str]
) -> list[tuple[str, str]]:
    """``(name, type)`` per column of a batch written with ``schema``, the
    type being Redshift's. Refuses a column with no Redshift type, and two
    columns that ``fold`` to one name, which Redshift would store as one."""
    columns = []
    spellings: dict[str, list[str]] = {}
    for field in schema:
        type_ = redshift_type(field.type)
        if type_ is None:
            raise RedshiftErrorCode.REDSHIFT_23.exception(
                column=field.name, table=table, type=str(field.type)
            )
        columns.append((field.name, type_))
        spellings.setdefault(fold(field.name), []).append(field.name)
    for names in spellings.values():
        if len(names) > 1:
            raise RedshiftErrorCode.REDSHIFT_24.exception(
                table=table, columns=", ".join(repr(name) for name in names)
            )
    return columns


# --- The table -------------------------------------------------------


def stored_type(
    data_type: str,
    length: int | None,
    precision: int | None,
    scale: int | None,
) -> str:
    """The type of a table's column, from its row in
    ``information_schema.columns``, in the spelling :func:`redshift_type`
    gives a batch's."""
    name = data_type.strip().lower()
    if name in _STORED:
        return _STORED[name]
    if name in _STORED_SIZED:
        sized = _STORED_SIZED[name]
        return f"{sized}({length})" if length is not None else sized
    if name in ("numeric", "decimal"):
        return f"DECIMAL({precision},{scale or 0})"
    return data_type.strip().upper()


def _parse(type_: str) -> tuple[str, int | None, int | None]:
    match = _TYPE.match(type_)
    if match is None:
        return type_.strip().upper(), None, None
    base = " ".join(match[1].upper().split())
    return (
        base,
        int(match[2]) if match[2] else None,
        int(match[3]) if match[3] else 0 if match[2] else None,
    )


def same_base(old: str, new: str) -> bool:
    return _parse(old)[0] == _parse(new)[0]


def can_widen(old: str, new: str) -> bool:
    """Whether Redshift can alter a column of type ``old`` to ``new``: only
    a ``VARCHAR`` to a longer one."""
    old_base, old_length, _ = _parse(old)
    new_base, new_length, _ = _parse(new)
    return (
        old_base == new_base == "VARCHAR"
        and old_length is not None
        and new_length is not None
        and new_length > old_length
    )


def holds(stored: str, batch: str) -> bool:
    """Whether a column of type ``stored`` holds every value of the type
    ``batch``, whatever the values are.

    The catalog reports a ``VARBYTE`` without its length, so one of unknown
    length is taken to hold any bytes: a value too long for it fails the load.
    """
    stored_base, stored_size, stored_scale = _parse(stored)
    batch_base, batch_size, batch_scale = _parse(batch)
    if stored_base == batch_base == "VARBYTE" and stored_size is None:
        return True
    if (stored_base, stored_size, stored_scale) == (
        batch_base,
        batch_size,
        batch_scale,
    ):
        return True
    if stored_base in _INTEGER_BITS and batch_base in _INTEGER_BITS:
        return _INTEGER_BITS[stored_base] >= _INTEGER_BITS[batch_base]
    if stored_base == "DECIMAL" and stored_size is not None:
        whole = stored_size - (stored_scale or 0)
        if batch_base in _INTEGER_DIGITS:
            return whole >= _INTEGER_DIGITS[batch_base]
        if batch_base == "DECIMAL" and batch_size is not None:
            return (stored_scale or 0) >= (batch_scale or 0) and whole >= (
                batch_size - (batch_scale or 0)
            )
    if stored_base == "DOUBLE PRECISION" and batch_base == "REAL":
        return True
    if stored_base == batch_base and stored_base in _LENGTHS:
        return (stored_size or 0) >= (batch_size or 0)
    return False


def holder(stored: str, batch: str) -> Callable[[Any], bool] | None:
    """Whether a column of type ``stored`` holds a given value of the type
    ``batch``, when both are whole or decimal numbers; ``None`` for any other
    pair, and for a batch decimal with more fractional digits than the column
    keeps, which Redshift would round away."""
    stored_base, stored_size, stored_scale = _parse(stored)
    batch_base, _, batch_scale = _parse(batch)
    numeric = (*_INTEGER_BITS, "DECIMAL")
    if stored_base not in numeric or batch_base not in numeric:
        return None
    if stored_base in _INTEGER_BITS:
        if batch_base not in _INTEGER_BITS:
            return None
        limit = 2 ** (_INTEGER_BITS[stored_base] - 1)
        return lambda value: -limit <= value < limit
    if stored_size is None or (batch_scale or 0) > (stored_scale or 0):
        return None
    bound = Decimal(10) ** (stored_size - (stored_scale or 0))
    return lambda value: -bound < Decimal(value) < bound


def length_of(stored: str, batch: str) -> int | None:
    """The length in bytes a column of type ``stored`` takes of a value of
    the type ``batch``, when one is text or bytes landing in the other of its
    kind; ``None`` for any other pair."""
    stored_base, stored_size, _ = _parse(stored)
    batch_base, _, _ = _parse(batch)
    text = ("CHAR", "VARCHAR")
    if stored_size is None:
        return None
    if stored_base in text and batch_base in text:
        return stored_size
    if stored_base == batch_base == "VARBYTE":
        return stored_size
    return None
