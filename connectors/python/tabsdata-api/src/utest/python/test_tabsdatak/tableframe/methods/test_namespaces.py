#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import datetime

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame, functions as td
from tabsdatak.tableframe.binary import ExprBinaryNameSpace
from tabsdatak.tableframe.expr import Expr
from tabsdatak.tableframe.list import ExprListNameSpace
from tabsdatak.tableframe.struct import ExprStructNameSpace

pytestmark = pytest.mark.tableframe

DATA = {
    "items": [[1, None, 3], [], None],
    "flags": [[True, False], [False, None], []],
    "pair": [{"x": 1, "y": "p"}, {"x": 2, "y": None}, {"x": None, "y": "r"}],
    "day": ["2026-01-15", "2026-02-20", "not a day"],
    "raw": [b"\x00\xff", b"ab", None],
}


def _frame() -> TableFrame:
    return TableFrame.from_polars(pl.LazyFrame(DATA))


def _values(expression: Expr) -> list:
    return _frame().select(expression.alias("out"))._to_polars_df()["out"].to_list()


def test_the_namespaces_are_wrapped():
    column = td.col("items")
    assert type(column.list) is ExprListNameSpace
    assert type(column.struct) is ExprStructNameSpace
    assert type(column.bin) is ExprBinaryNameSpace
    assert type(column.list.len()) is Expr
    assert not hasattr(column.list, "explode")
    assert not hasattr(column.struct, "unnest")
    assert not hasattr(column.bin, "decode")


def test_list_len_counts_the_items():
    assert _values(td.col("items").list.len()) == [3, 0, None]


def test_list_drop_nulls_removes_the_null_items():
    assert _values(td.col("items").list.drop_nulls()) == [[1, 3], [], None]


def test_list_any_tests_the_boolean_items():
    assert _values(td.col("flags").list.any()) == [True, False, False]
    assert _values(td.col("flags").list.any(ignore_nulls=False)) == [True, None, False]


def test_list_eval_runs_an_expression_on_the_items():
    doubled = td.col("items").list.eval(td.element() * 2)
    assert _values(doubled) == [[2, None, 6], [], None]
    large = td.col("items").list.eval(td.element() > 2).list.any()
    assert _values(large) == [True, False, None]
    known = td.col("items").list.eval(td.element().is_not_null()).list.len()
    assert _values(known) == [3, 0, None]


def test_list_methods_work_on_a_list_built_from_columns():
    frame = TableFrame.from_polars(pl.LazyFrame({"a": [1, None], "b": [3, 4]}))
    reasons = td.concat_list(
        td.when(td.col("a").is_null()).then(td.lit("a is null")),
        td.when(td.col("b") > 3).then(td.lit("b is large")),
    ).list.drop_nulls()
    out = frame.select(reasons.alias("reasons"), reasons.list.len().alias("count"))
    assert out._to_polars_df().rows() == [([], 0), (["a is null", "b is large"], 2)]


def test_struct_field_extracts_fields_as_columns():
    assert _values(td.col("pair").struct.field("x")) == [1, 2, None]
    frame = _frame().select(td.col("pair").struct.field("y", "x"))
    assert frame._to_polars_df().select("y", "x").rows() == [
        ("p", 1),
        (None, 2),
        ("r", None),
    ]
    every = _frame().select(td.col("pair").struct.field("*"))
    assert every._to_polars_df().columns == ["x", "y"]


def test_struct_json_encode_writes_the_fields_in_order():
    assert _values(td.col("pair").struct.json_encode()) == [
        '{"x":1,"y":"p"}',
        '{"x":2,"y":null}',
        '{"x":null,"y":"r"}',
    ]
    built = td.struct(y=td.col("day"), n=td.col("items").list.len())
    assert _values(built.struct.json_encode())[0] == '{"y":"2026-01-15","n":3}'


def test_bin_encode_writes_binary_values_as_text():
    assert _values(td.col("raw").bin.encode("hex")) == ["00ff", "6162", None]
    assert _values(td.col("raw").bin.encode("base64")) == ["AP8=", "YWI=", None]


def test_the_text_of_a_row_is_written_as_hex():
    text = td.struct("day").struct.json_encode()
    frame = _frame().select(text.cast(pl.Binary).bin.encode("hex").alias("hex"))
    assert frame._to_polars_df()["hex"][0] == b'{"day":"2026-01-15"}'.hex()


def test_str_strptime_parses_into_the_given_type():
    days = td.col("day").str.strptime(pl.Date, "%Y-%m-%d", strict=False)
    assert _values(days) == [
        datetime.date(2026, 1, 15),
        datetime.date(2026, 2, 20),
        None,
    ]
    moments = td.col("day").str.strptime(pl.Datetime, "%Y-%m-%d", strict=False)
    assert _values(moments)[0] == datetime.datetime(2026, 1, 15)
    with pytest.raises(pl.exceptions.InvalidOperationError):
        _values(td.col("day").str.strptime(pl.Date, "%Y-%m-%d"))
