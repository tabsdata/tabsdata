#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame, functions as td
from tabsdatak.tableframe._engine.taxonomy.frame import CreationMode
from tabsdatak.tableframe.expr import Expr

pytestmark = pytest.mark.tableframe

DATA = {
    "id": [1, 2, 3, 4, 5, 6],
    "g": ["x", "y", "x", "x", "y", "z"],
    "v": [20, 5, None, 30, 50, 50],
}


def _frame() -> TableFrame:
    return TableFrame._build(pl.LazyFrame(DATA), CreationMode.RAW, idx=0)


def _values(expression: Expr, frame: TableFrame | None = None) -> list:
    frame = (frame or _frame()).with_columns(expression.alias("out")).sort("id")
    return frame._to_polars_df()["out"].to_list()


def test_shift_moves_the_values_by_rows():
    assert _values(td.col("v").shift(1)) == [None, 20, 5, None, 30, 50]
    assert _values(td.col("v").shift(-2)) == [None, 30, 50, 50, None, None]
    assert _values(td.col("v").shift(1, fill_value=0))[0] == 0
    assert _values(td.col("v").shift())[1] == 20


def test_cum_sum_is_the_running_total():
    assert _values(td.col("v").cum_sum()) == [20, 25, None, 55, 105, 155]
    assert _values(td.col("id").cum_sum(reverse=True)) == [21, 20, 18, 15, 11, 6]


def test_forward_fill_carries_the_last_value():
    assert _values(td.col("v").forward_fill()) == [20, 5, 5, 30, 50, 50]
    spaced = TableFrame.from_polars(
        pl.LazyFrame({"id": [1, 2, 3, 4], "v": [1, None, None, None]})
    )
    assert _values(td.col("v").forward_fill(limit=1), spaced) == [1, 1, None, None]


def test_over_gives_each_row_the_result_of_its_group():
    assert _values(td.col("v").sum().over("g")) == [50, 55, 50, 50, 55, 50]
    assert _values(td.len().over("g")) == [3, 2, 3, 3, 2, 1]
    assert _values(td.col("v").max().over(td.col("g") == "x")) == [30, 50, 30, 30, 50, 50]
    assert _values(td.col("id").sum().over("g", td.col("v").is_null())) == [
        5,
        7,
        3,
        5,
        7,
        6,
    ]


def test_over_orders_the_rows_of_each_group():
    previous = td.col("id").shift(1).over("g", order_by="id")
    assert _values(previous) == [None, None, 1, 3, 2, None]
    latest_first = td.col("id").shift(1).over("g", order_by="id", descending=True)
    assert _values(latest_first) == [3, 5, 4, None, None, None]
    running = td.col("id").cum_sum().over("g", order_by="id")
    assert _values(running) == [1, 2, 4, 8, 7, 6]
    numbered = td.int_range(td.len()).over("g", order_by="id")
    assert _values(numbered) == [0, 0, 1, 2, 1, 0]


def test_over_does_not_depend_on_the_order_of_the_rows_when_ordered():
    frame = _frame().sort("v", descending=True)
    running = td.col("id").cum_sum().over("g", order_by="id")
    assert _values(running, frame) == [1, 2, 4, 8, 7, 6]


def test_over_can_give_each_row_the_values_of_its_group():
    joined = td.col("id").over("g", mapping_strategy="join")
    assert [sorted(values) for values in _values(joined)] == [
        [1, 3, 4],
        [2, 5],
        [1, 3, 4],
        [1, 3, 4],
        [2, 5],
        [6],
    ]


def test_a_pattern_in_a_window_leaves_out_the_internal_columns():
    frame = TableFrame._build(pl.LazyFrame({"g": ["x", "x", "y"]}), CreationMode.RAW, idx=0)
    for pattern in ("*", "^.*$"):
        counted = frame.with_columns(td.len().over(pattern).alias("out"))
        assert counted._to_polars_df()["out"].to_list() == [2, 2, 1]
    numbered = td.int_range(td.len()).over("g", order_by="^.*$")
    assert frame.with_columns(numbered.alias("out"))._to_polars_df()["out"].to_list() == [
        0,
        1,
        0,
    ]


def test_sort_by_orders_the_values_inside_an_aggregation():
    frame = _frame().group_by("g").agg(
        td.col("id").sort_by("v", descending=True, nulls_last=True).first().alias("top"),
        td.col("id").sort_by("v", "id").alias("ordered"),
    )
    rows = {row[0]: row[1:] for row in frame._to_polars_df().rows()}
    assert rows == {"x": (4, [3, 1, 4]), "y": (5, [2, 5]), "z": (6, [6])}


def test_window_methods_give_expressions():
    column = td.col("v")
    for expression in (
        column.shift(1),
        column.cum_sum(),
        column.forward_fill(),
        column.sort_by("id"),
        column.sum().over("g"),
    ):
        assert type(expression) is Expr
