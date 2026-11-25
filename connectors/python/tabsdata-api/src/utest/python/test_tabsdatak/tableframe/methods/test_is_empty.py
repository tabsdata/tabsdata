#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import polars as pl
import pytest
from polars.io.plugins import register_io_source

from tabsdatak.tableframe import TableFrame
from tabsdatak.tableframe.functions import col

pytestmark = pytest.mark.tableframe


def _frame(data: dict, schema: dict | None = None) -> TableFrame:
    return TableFrame.from_polars(pl.LazyFrame(data, schema=schema))


def test_is_empty_is_false_when_there_are_rows():
    assert _frame({"a": [1]}).is_empty() is False
    assert _frame({"a": [1, 2, 3]}).is_empty() is False


def test_is_empty_is_true_when_there_are_no_rows():
    assert _frame({"a": []}, schema={"a": pl.Int64}).is_empty() is True
    assert TableFrame.empty().is_empty() is True
    assert TableFrame.empty(schema={"a": pl.Int64}).is_empty() is True


def test_is_empty_counts_a_row_of_nulls():
    assert _frame({"a": [None]}, schema={"a": pl.Int64}).is_empty() is False


def test_is_empty_follows_the_operations_before_it():
    frame = _frame({"a": [1, 2, 3], "g": ["x", "y", "x"]})
    assert frame.filter(col("a") > 2).is_empty() is False
    assert frame.filter(col("a") > 3).is_empty() is True
    assert frame.sort("a").is_empty() is False
    assert frame.group_by("g").agg(col("a").sum()).is_empty() is False
    assert frame.filter(col("a") > 3).group_by("g").agg(col("a").sum()).is_empty()
    assert frame.clear().is_empty() is True
    assert frame.head(0).is_empty() is True


def test_is_empty_leaves_the_frame_usable():
    frame = _frame({"a": [1, 2, 3]})
    assert frame.is_empty() is False
    assert frame._to_polars_df()["a"].to_list() == [1, 2, 3]


def test_is_empty_stops_at_the_first_row():
    batches = 10_000
    served: list[int] = []

    def source(with_columns, predicate, n_rows, batch_size):
        for batch in range(batches):
            served.append(batch)
            yield pl.DataFrame({"a": [batch]})

    scanned = register_io_source(source, schema={"a": pl.Int64})
    assert TableFrame.from_polars(scanned).is_empty() is False
    assert len(served) < batches // 10
