#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import warnings

import polars as pl
import polars.selectors as cs
import pytest

from tabsdatak.tableframe import TableFrame
from tabsdatak.tableframe import functions as td

pytestmark = pytest.mark.tableframe

MESSAGE = "a polars expression was passed in"


def _frame() -> TableFrame:
    return TableFrame.from_dict({"a": [2, 1, 3], "b": [4, 5, 6]})


def _values(frame: TableFrame, column: str) -> list:
    return frame._to_polars_df()[column].to_list()


@pytest.mark.parametrize(
    "call",
    [
        lambda frame: frame.select(pl.col("a").sort()),
        lambda frame: frame.select([pl.col("a").sort()]),
        lambda frame: frame.select(a=pl.col("a").sort()),
        lambda frame: frame.select(cs.by_name("a").sort()),
        lambda frame: frame.select(td.coalesce("b", pl.col("a").sort()).alias("a")),
    ],
    ids=["positional", "listed", "named", "selector", "function argument"],
)
def test_a_polars_expression_warns_at_the_callers_line_and_still_runs(call):
    with pytest.warns(FutureWarning, match=MESSAGE) as caught:
        selected = call(_frame())
    assert [warning.filename for warning in caught] == [__file__]
    assert ".sort(asc)" in str(caught[0].message)
    assert _values(selected, "a")[0] in (1, 4)


def test_the_tableframe_api_and_plain_values_do_not_warn():
    frame = _frame()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        frame.select(td.col("a"), "b", td.lit(1).alias("one"))
        frame.with_columns(td.col("a").cast(pl.Int32))
        frame.cast(pl.Int32)
        frame.filter(td.col("a") > 1)
        frame.sort("a")


def test_a_long_expression_is_cut_in_the_message():
    long = pl.sum_horizontal(*(pl.col("a") + index for index in range(100)))
    with pytest.warns(FutureWarning, match=MESSAGE) as caught:
        _frame().select(long.alias("total"))
    text = str(caught[0].message)
    assert "..." in text
    assert len(text) < 400
