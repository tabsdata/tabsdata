#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame
from tabsdatak.tableframe.expr import Expr
from tabsdatak.tableframe.functions import col, lit, when
from tabsdatak.tableframe.whenthen import ChainedThen, ChainedWhen, Then, When

pytestmark = pytest.mark.tableframe

DATA = {"v": [5, 50, 500, None], "w": [1, 2, 3, 4]}


def _frame() -> TableFrame:
    return TableFrame.from_polars(pl.LazyFrame(DATA))


def _column(frame: TableFrame, name: str) -> list:
    return frame._to_polars_df()[name].to_list()


def test_when_then_otherwise_chooses_a_value_per_row():
    size = when(col("v") > 100).then(lit("high")).otherwise(lit("low")).alias("size")
    assert isinstance(size, Expr)
    frame = _frame().with_columns(size)
    assert _column(frame, "size") == ["low", "low", "high", "low"]


def test_a_then_without_otherwise_leaves_the_other_rows_null():
    frame = _frame().with_columns(when(col("v") > 100).then(col("w")).alias("large"))
    assert _column(frame, "large") == [None, None, 3, None]


def test_chained_conditions_are_tried_in_order():
    size = (
        when(col("v") > 100)
        .then(lit("high"))
        .when(col("v") > 10)
        .then(lit("medium"))
        .when(col("v") > 0)
        .then(lit("low"))
        .otherwise(lit("none"))
    )
    frame = _frame().select(size.alias("size"))
    assert _column(frame, "size") == ["low", "medium", "high", "none"]


def test_chained_conditions_without_otherwise_leave_the_other_rows_null():
    size = when(col("v") > 100).then(1).when(col("v") > 10).then(2)
    frame = _frame().select("w", size.alias("size"))
    assert _column(frame, "size") == [None, 2, 1, None]


def test_several_conditions_are_combined():
    both = when(col("v") > 10, col("w") < 3).then(1).otherwise(0)
    named = when(w=2).then(1).otherwise(0)
    frame = _frame().with_columns(both.alias("both"), named.alias("named"))
    assert _column(frame, "both") == [0, 1, 0, 0]
    assert _column(frame, "named") == [0, 1, 0, 0]


def test_each_step_gives_its_own_wrapper():
    first = when(col("v") > 100)
    then = first.then(1)
    again = then.when(col("v") > 10)
    chained = again.then(2)
    assert type(first) is When
    assert type(then) is Then
    assert type(again) is ChainedWhen
    assert type(chained) is ChainedThen
    assert type(then.otherwise(0)) is Expr
    assert type(chained.otherwise(0)) is Expr


@pytest.mark.parametrize(
    "then",
    [
        lambda: when(col("v") > 100).then(col("w")),
        lambda: when(col("v") > 100).then(col("w")).when(col("v") > 10).then(0),
    ],
    ids=["then", "chained then"],
)
def test_a_then_is_an_expression(then):
    assert isinstance(then(), Expr)
    doubled = (then() * 2).alias("doubled")
    assert type(doubled) is Expr
    frame = _frame().with_columns(doubled, then().is_null().alias("missing"))
    assert _column(frame, "doubled")[2] == 6
    assert _column(frame, "missing")[0] is True


def test_a_then_has_the_expression_members_only():
    then = when(col("v") > 100).then(1)
    assert hasattr(then, "alias")
    assert not hasattr(then, "map_batches")
    assert not hasattr(when(col("v") > 100), "alias")


def test_a_conditional_is_used_in_a_filter_and_an_aggregation():
    frame = _frame()
    kept = frame.filter(when(col("v").is_null()).then(False).otherwise(col("v") > 10))
    assert _column(kept, "v") == [50, 500]
    counted = frame.group_by(when(col("v") > 10).then(1).otherwise(0).alias("big")).agg(
        col("w").sum()
    )
    assert sorted(counted._to_polars_df().rows()) == [(0, 5), (1, 5)]
