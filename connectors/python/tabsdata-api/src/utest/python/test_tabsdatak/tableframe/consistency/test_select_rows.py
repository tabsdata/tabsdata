#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import functools
import io
import itertools
import logging
import random
import warnings

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame
from tabsdatak.tableframe import functions as td
from tabsdatak.tableframe._core.translate import unwrap
from tabsdatak.tableframe._engine.column.moving import (
    _move_of,
    _reads,
    _tree,
    move_rows_first,
)
from tabsdatak.tableframe._engine.column.selection import (
    DEEP,
    READ_BACK_DEPTH,
    _POSITIONAL,
    _RENAMES,
    _depth,
    _operation,
    _with_placeholder_columns,
    keeps_rows,
)
from tabsdatak.tableframe._engine.taxonomy.frame import CreationMode

pytestmark = pytest.mark.tableframe

ENGINES = ["in-memory", "streaming"]
VERSION = "$td.ver.version"
ROWS = 1_000

A = pl.col("a")
B = pl.col("b")
K = pl.col("k")
S = pl.col("s")
ITEMS = pl.col("items")
PAIR = pl.col("pair")

ELEMENTWISE = {
    "column": A,
    "alias": A.alias("x"),
    "arithmetic": A + 1,
    "two columns": A + B,
    "cast": A.cast(pl.String),
    "when": pl.when(A > 3).then(B).otherwise(0),
    "when without otherwise": pl.when(A > 3).then(B),
    "coalesce": pl.coalesce(B, A),
    "struct": pl.struct(A, B),
    "struct json": pl.struct(A, B).struct.json_encode(),
    "struct field": PAIR.struct.field("x"),
    "concat_list": pl.concat_list(A, B),
    "any_horizontal": pl.any_horizontal(A > 3, B > 3),
    "all_horizontal": pl.all_horizontal(A > 3, B > 3),
    "string": S.str.to_uppercase(),
    "strptime": S.str.strptime(pl.Date, "%Y", strict=False),
    "binary": S.cast(pl.Binary).bin.encode("hex"),
    "list length": ITEMS.list.len(),
    "list eval": ITEMS.list.eval(pl.element() + 1),
    "list eval of a sort": ITEMS.list.eval(pl.element().sort()),
    "list any": ITEMS.list.eval(pl.element() > 3).list.any(),
    "list n_unique": ITEMS.list.n_unique(),
    "hash": A.hash(0),
    "is_in": A.is_in([1, 2]),
    "is_in a column": A.is_in(B.implode()),
    "fill_null with a column": B.fill_null(A),
    "clip": A.clip(B, B + 3),
    "kept name": (A + 1).name.keep(),
    "minus an aggregate": A - A.mean(),
    "plus an aggregate": A + B.sum(),
    "aggregate first of a sort": A + A.sort().first(),
    "window sum": A.sum().over("k"),
    "window length": pl.len().over("k") - 1,
    "window by an expression": A.mean().over(K + 1),
    "window rank": A.rank().over("k"),
}

POSITIONAL = {
    "shift": A.shift(1),
    "shift with a fill value": A.shift(1, fill_value=0),
    "window shift": A.shift(1).over("k"),
    "cum_sum": A.cum_sum(),
    "ordered window cum_sum": A.cum_sum().over("k", order_by="b"),
    "cum_count": A.cum_count(),
    "cum_max": A.cum_max(),
    "cum_min": A.cum_min(),
    "cum_prod": A.cum_prod(),
    "diff": A.diff(),
    "rank": A.rank(),
    "forward_fill": B.forward_fill(),
    "backward_fill": B.backward_fill(),
    "rolling sum": A.rolling_sum(2),
    "rolling mean": A.rolling_mean(3),
    "rolling quantile": A.rolling_quantile(0.5, window_size=3),
    "ewm_mean": A.ewm_mean(alpha=0.5),
    "ewm_std": A.ewm_std(alpha=0.5),
    "ewm_var": A.ewm_var(alpha=0.5),
    "pct_change": A.pct_change(),
    "interpolate": B.interpolate(),
    "is_duplicated": K.is_duplicated(),
    "is_unique": K.is_unique(),
    "is_first_distinct": K.is_first_distinct(),
    "is_last_distinct": K.is_last_distinct(),
    "rle_id": K.rle_id(),
    "peak_max": A.peak_max(),
    "peak_min": A.peak_min(),
    "cumulative eval": A.cumulative_eval(pl.element().sum()),
    "window joined": A.over("k", mapping_strategy="join"),
    "over a shift": A.shift(1).abs(),
    "shift plus column": A.shift(1) + A,
    "shift of a cum_sum": A.cum_sum().shift(1),
    "when on a shift": pl.when(A.shift(1) > 2).then(1).otherwise(0),
    "struct with a shift": pl.struct(A, A.shift(1).alias("previous")),
    "alias of a shift": A.shift(1).alias("previous"),
    "kept name of a shift": A.shift(1).name.keep(),
    "suffixed shift": A.shift(1).name.suffix("_previous"),
    "alias of a window shift": A.shift(1).over("k").alias("previous"),
    "row numbers": pl.int_range(pl.len()),
    "row numbers from zero": pl.int_range(0, pl.len()),
    "row numbers from one": pl.int_range(1, pl.len() + 1),
    "typed row numbers": pl.int_range(pl.len(), dtype=pl.Int32),
    "row numbers plus one": pl.int_range(pl.len()) + 1,
    "row numbers in a window": pl.int_range(pl.len()).over("k"),
}

MOVED = {
    "sort": A.sort(),
    "reverse": A.reverse(),
    "shuffle": A.shuffle(seed=1),
    "sort_by": A.sort_by("b"),
    "arg_sort": A.arg_sort(),
    "sample": A.sample(fraction=1.0, shuffle=True, seed=3),
    "gather": A.gather(pl.int_range(pl.len()).reverse()),
    "top_k": A.top_k(ROWS),
    "unique": A.unique().sort(),
    "filter": A.filter(A > 3),
    "head": A.head(2),
    "diff that drops the first rows": A.diff(1, null_behavior="drop"),
    "diff that drops the last rows": A.diff(-1, null_behavior="drop"),
    "abs of a diff that drops rows": A.diff(1, null_behavior="drop").abs(),
    "explode": ITEMS.explode(),
    "alias of a sort": A.sort().alias("z"),
    "kept name of a sort": A.sort().name.keep(),
    "suffixed sort": A.sort().name.suffix("_sorted"),
    "abs of a sort": A.sort().abs(),
    "cast of a sort": A.sort().cast(pl.String),
    "column plus its sort": A + A.sort(),
    "sort plus a literal": A.sort(descending=True) + pl.lit(1),
    "struct with a sort": pl.struct(A, B.sort()),
    "coalesce with a reverse": pl.coalesce(B, A.reverse()),
    "concat_list with a sort": pl.concat_list(A, B.sort()),
    "any_horizontal with a sort": pl.any_horizontal(A > 3, B.sort() > 3),
    "when on a sort": pl.when(A.sort() > 3).then(1).otherwise(0),
    "then a sort": pl.when(A > 3).then(A.sort()).otherwise(0),
    "string of a sort": S.sort().str.to_uppercase(),
    "list length of a sort": ITEMS.sort().list.len(),
    "list eval of a sort": ITEMS.sort().list.eval(pl.element() + 1),
    "struct field of a sort": PAIR.sort().struct.field("x"),
    "fill_null with a sort": B.fill_null(A.sort()),
    "clip by a sort": A.clip(A.sort(), A.sort() + 9),
    "is_in of a sort": A.sort().is_in([1, 2]),
    "set_sorted of a sort": A.sort().set_sorted(),
    "shift of a sort": A.sort().shift(1),
    "cum_sum of a reverse": A.reverse().cum_sum(),
    "forward_fill of a sort": B.sort().forward_fill(),
    "rank of a sort": A.sort().rank(),
    "window sort": A.sort().over("k"),
    "window reverse": A.reverse().over("k"),
    "window sort_by": A.sort_by(B).over("k"),
    "window shift of a reverse": A.reverse().shift(1).over("k"),
    "window of an operation on a sort": (A.sort() + 1).over("k"),
    "window by a sorted key": A.sum().over(K.sort()),
    "window exploded": A.over("k", mapping_strategy="explode"),
}

BY_ANOTHER_COLUMN = {
    "rolling_sum_by": A.rolling_sum_by("day", "2d"),
    "rolling_mean_by": A.rolling_mean_by("day", "2d"),
    "ewm_mean_by": A.ewm_mean_by("day", half_life="1d"),
    "interpolate_by": B.interpolate_by("a"),
}

SELECTORS = {
    "wildcard in an operation": pl.all().is_null(),
    "regex in an operation": pl.col("^(a|b)$") + 1,
    "data type in an operation": pl.col(pl.Int64).cast(pl.String),
    "renamed wildcard": pl.all().name.suffix("_x"),
    "struct of a wildcard": pl.struct(pl.all()),
    "struct of a wildcard as json": pl.struct(pl.all()).struct.json_encode(),
    "any_horizontal of a wildcard": pl.any_horizontal(pl.all().is_null()),
    "coalesce of a regex": pl.coalesce(pl.col("^(a|b)$")),
    "condition on a regex": pl.when(pl.all_horizontal(pl.col("^(a|b)$") > 3))
    .then(A)
    .otherwise(0),
    "window shift of a regex": pl.col("^(a|b)$").shift(1).over("k"),
    "window by a regex": A.sum().over(pl.col("^k$")),
}

MOVED_SELECTORS = {
    "sort of a wildcard": pl.all().sort(),
    "reverse of a regex": pl.col("^(a|b)$").reverse(),
    "struct of a sorted wildcard": pl.struct(pl.all().sort()),
    "operation on a sorted regex": pl.col("^(a|b)$").sort() + 1,
    "window sort of a regex": pl.col("^(a|b)$").sort().over("k"),
    "unique wildcard": pl.all().unique(),
    "struct fields of a regex": pl.col("^pair$").struct.unnest(),
}

UNKNOWN = {
    "struct fields": PAIR.struct.unnest(),
    "named struct fields": PAIR.struct.field("x", "y"),
    "operation on struct fields": PAIR.struct.field("*").abs(),
    "struct of struct fields": pl.struct(PAIR.struct.unnest()),
    "window by struct fields": A.sum().over(PAIR.struct.unnest()),
    "python function": A.map_batches(lambda values: values),
    "fixed range": pl.int_range(5),
    "range short of the rows": pl.int_range(1, pl.len()),
    "range past the rows": pl.int_range(0, pl.len() + 1),
    "stepped range": pl.int_range(0, pl.len(), 2),
    "range from a column": pl.int_range(A.first(), pl.len() + A.first()),
    "reversed row numbers": pl.int_range(pl.len()).reverse(),
    "rolling of a sort": A.sort().rolling_sum(2),
}

SINGLE = {
    "literal": pl.lit(7),
    "aggregate": A.sum(),
    "length": pl.len(),
    "first": A.first(),
    "shifted literal": pl.lit(1).shift(1),
}

OPERATIONS = {
    "CumCount": A.cum_count(),
    "CumMax": A.cum_max(),
    "CumMin": A.cum_min(),
    "CumProd": A.cum_prod(),
    "CumSum": A.cum_sum(),
    "Diff.Ignore": A.diff(),
    "Diff.Drop": A.diff(1, null_behavior="drop"),
    "FillNullWithStrategy": A.forward_fill(),
    "RollingExpr": A.rolling_sum(2),
    "RollingExprBy": A.rolling_sum_by("day", "2d"),
    "EwmMean": A.ewm_mean(alpha=0.5),
    "EwmMeanBy": A.ewm_mean_by("day", half_life="1d"),
    "EwmStd": A.ewm_std(alpha=0.5),
    "EwmVar": A.ewm_var(alpha=0.5),
    "PctChange": A.pct_change(),
    "Interpolate": A.interpolate(),
    "InterpolateBy": A.interpolate_by("b"),
    "Boolean.IsDuplicated": A.is_duplicated(),
    "Boolean.IsFirstDistinct": A.is_first_distinct(),
    "Boolean.IsLastDistinct": A.is_last_distinct(),
    "Boolean.IsUnique": A.is_unique(),
    "RLEID": A.rle_id(),
    "PeakMax": A.peak_max(),
    "PeakMin": A.peak_min(),
    "Boolean": (A > 3).any(),
    "Rank": A.rank(),
    "Shift": A.shift(1),
    "ShiftAndFill": A.shift(1, fill_value=0),
    "Over": A.sum().over("k"),
    "Alias": A.shift(1).alias("previous"),
    "KeepName": A.shift(1).name.keep(),
    "RenameAlias": A.shift(1).name.suffix("_previous"),
}


def _named(cases: dict) -> dict:
    return {"argvalues": list(cases.values()), "ids": list(cases)}


def _data(rows: int = 40) -> pl.DataFrame:
    values = [(position * 37) % 101 + 1 for position in range(rows)]
    return pl.DataFrame({
        "a": values,
        "b": [None if value % 4 == 0 else value * 3 % 17 for value in values],
        "k": [value % 3 for value in values],
        "s": [str(2000 + value) for value in values],
        "items": [[value, value + 1][: value % 2 + 1] for value in values],
        "pair": [{"x": value, "y": -value} for value in values],
    })


def _dated(data: pl.DataFrame) -> pl.DataFrame:
    start = pl.date(2026, 1, 1)
    return data.with_columns(
        day=start + pl.duration(days=pl.int_range(pl.len()))
    ).set_sorted("day")


def _moved(rows: int, seed: int) -> list[int]:
    return random.Random(seed).sample(range(rows), rows)


@pytest.mark.parametrize(
    "expression", **_named(ELEMENTWISE | POSITIONAL | BY_ANOTHER_COLUMN)
)
def test_an_expression_that_keeps_each_row_in_place_keeps_the_rows(expression):
    assert keeps_rows(["k", expression])
    assert keeps_rows([expression])


@pytest.mark.parametrize("expression", **_named(SELECTORS))
def test_a_selector_inside_an_operation_keeps_the_rows_like_a_column(expression):
    assert keeps_rows(["k", expression])
    assert keeps_rows([expression])
    data = _data()
    assert data.select(expression).height == data.height


@pytest.mark.parametrize("expression", **_named(MOVED | MOVED_SELECTORS | UNKNOWN))
def test_an_expression_that_may_move_rows_does_not_keep_them(expression):
    assert not keeps_rows(["k", expression])
    assert not keeps_rows([expression])


@pytest.mark.parametrize("expression", **_named(SINGLE))
def test_a_single_value_keeps_the_rows_only_beside_a_column(expression):
    assert keeps_rows(["k", expression])
    assert not keeps_rows([expression])
    assert not keeps_rows([expression, pl.lit(1).alias("one")])


def test_values_that_are_not_expressions_do_not_keep_the_rows():
    assert not keeps_rows(["k", 1])
    assert not keeps_rows([])


@pytest.mark.parametrize("seed", range(3))
@pytest.mark.parametrize("expression", **_named(ELEMENTWISE))
def test_a_kept_elementwise_expression_follows_its_rows_when_they_move(
    expression, seed
):
    data = _data()
    order = _moved(data.height, seed)
    moved_first = data[order].select(expression.alias("out"))
    moved_after = data.select(expression.alias("out"))[order]
    assert moved_first.equals(moved_after, null_equal=True)


@pytest.mark.parametrize(
    "expression", **_named(ELEMENTWISE | POSITIONAL | BY_ANOTHER_COLUMN)
)
def test_a_kept_expression_gives_one_value_per_row(expression):
    data = _dated(_data())
    assert data.select(expression).height == data.height


@pytest.mark.parametrize(("name", "expression"), list(OPERATIONS.items()))
def test_polars_names_each_operation_the_check_reads_as_expected(name, expression):
    assert _operation(expression) == name


def test_a_selector_gives_way_to_a_column():
    structure = _with_placeholder_columns(pl.struct(pl.all(), pl.col("^k.*$") + 1, "a"))
    assert structure.meta.root_names() == ["", "", "a"]
    assert not structure.meta.has_multiple_outputs()
    assert _operation(pl.all()) == "Selector"


def test_a_window_that_leaves_the_rows_has_no_operation():
    assert _operation(A.over("k", mapping_strategy="join")) == "Over"
    assert _operation(A.over("k", mapping_strategy="explode")) is None


def test_an_evaluation_gives_way_to_its_input():
    for evaluation in (
        ITEMS.list.eval(pl.element() * 2),
        ITEMS.list.any(),
        pl.col("array").arr.eval(pl.element() * 2),
        pl.col("array").arr.any(),
        A.cumulative_eval(pl.element().sum()),
    ):
        structure = _with_placeholder_columns(evaluation)
        assert structure.meta.is_column_selection()


def _nested(depth: int) -> dict:
    chain = A
    branches = pl.when(A == 0).then(0)
    for level in range(1, depth):
        chain = chain + level
        branches = branches.when(A == level).then(level)
    return {"additions": chain, "branches": branches.otherwise(-1)}


@pytest.mark.parametrize("shape", ["additions", "branches"])
def test_a_deeply_nested_expression_keeps_the_rows(shape):
    assert keeps_rows(["k", _nested(300)[shape]])


def test_an_expression_is_read_back_only_to_place_a_placeholder(monkeypatch):
    def read_back(*args, **kwargs):
        raise AssertionError("read back")

    plain = A.is_in(list(range(1_000))) & (A.shift(1) > B)
    assert _with_placeholder_columns(plain) is plain
    monkeypatch.setattr(pl.Expr, "deserialize", read_back)
    assert keeps_rows(["k", plain])
    assert not keeps_rows(["k", pl.all().shift(1)])


def _calls(depth: int, inner: pl.Expr) -> pl.Expr:
    return functools.reduce(lambda nested, _: nested.abs(), range(depth), inner)


def _serialized_depth(expression: pl.Expr) -> int:
    import json

    return _depth(json.loads(expression.meta.serialize(format="json")))


def _reads_back(expression: pl.Expr) -> bool:
    text = expression.meta.serialize(format="json")
    try:
        pl.Expr.deserialize(io.StringIO(text), format="json")
    except pl.exceptions.ComputeError:
        return False
    return True


def test_polars_reads_back_an_expression_as_deep_as_the_check_expects():
    by_depth = {_serialized_depth(_calls(n, A)): _calls(n, A) for n in range(38, 46)}
    assert max(d for d, e in by_depth.items() if _reads_back(e)) <= READ_BACK_DEPTH
    assert min(d for d, e in by_depth.items() if not _reads_back(e)) > READ_BACK_DEPTH


@pytest.mark.parametrize(
    ("calls", "kept", "warned"),
    [(30, True, False), (36, True, True), (60, False, True), (400, False, True)],
    ids=["shallow", "close to the limit", "past the limit", "past parsing"],
)
def test_a_select_warns_of_an_expression_polars_is_close_to_not_reading_back(
    calls, kept, warned, caplog
):
    expression = _calls(calls, pl.all())
    assert (DEEP < _serialized_depth(_calls(min(calls, 100), A))) == warned
    assert keeps_rows(["k", expression]) == kept
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == warned
    assert all(str(READ_BACK_DEPTH) in record.getMessage() for record in warnings)


def test_a_deep_expression_that_is_not_read_back_does_not_warn(caplog):
    assert keeps_rows(["k", _calls(300, A)])
    assert not caplog.records


# What the check takes from polars: one of these failing after a polars
# upgrade names the part of selection.py to bring up to date.
PLACEHOLDERS = {
    "Selector": pl.all(),
    "IntRange": pl.int_range(pl.len()),
    "Eval": ITEMS.list.eval(pl.element() * 2),
}
READ_BACK_CALLS = 32
POLARS_CHECKED = "2.1.0"


def test_what_the_check_takes_from_polars_was_checked_with_this_polars():
    assert pl.__version__ == POLARS_CHECKED, (
        "selection.py and moving.py read the form polars serializes expressions"
        " in, which may change with any version: once the other tests of this"
        " module pass with the new one, name it here and in their docstrings."
    )


def test_every_operation_the_check_trusts_by_name_is_pinned():
    assert _POSITIONAL | _RENAMES <= set(OPERATIONS)


@pytest.mark.parametrize("name", sorted(_POSITIONAL))
def test_polars_counts_each_trusted_operation_as_keeping_the_length(name):
    assert OPERATIONS[name].meta.is_length_preserving()


def test_polars_writes_and_reads_back_an_expression_as_json_without_a_warning():
    expression = pl.when(A.shift(1) > B).then(pl.all().first()).otherwise(0)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        text = expression.meta.serialize(format="json")
        read_back = pl.Expr.deserialize(io.StringIO(text), format="json")
    assert read_back.meta.eq(expression)


@pytest.mark.parametrize(("marker", "expression"), list(PLACEHOLDERS.items()))
def test_polars_marks_what_needs_a_placeholder(marker, expression):
    assert f'"{marker}"' in (expression + 1).meta.serialize(format="json")


@pytest.mark.parametrize("expression", **_named(PLACEHOLDERS))
def test_an_expression_that_is_read_back_keeps_the_rows_many_calls_deep(expression):
    nested = functools.reduce(
        lambda inner, _: inner.abs(), range(READ_BACK_CALLS), expression
    )
    assert keeps_rows(["k", nested])


def _versioned(data: dict, idx: int, version: str) -> TableFrame:
    from datetime import datetime, timezone

    from tabsdatak.tableframe._engine.model.frame import DataVersion

    stamp = (
        DataVersion
        .builder()
        .with_execution(f"E{version}")
        .with_transaction(f"T{version}")
        .with_version(version)
        .with_logical(f"L{version}")
        .with_created(f"C{version}")
        .with_timestamp(datetime(2026, 1, 1, tzinfo=timezone.utc))
        .build()
    )
    return TableFrame._build(
        pl.LazyFrame(data), CreationMode.MUT, idx=idx, version=stamp
    )


def _stacked() -> TableFrame:
    from tabsdatak.tableframe import functions as td

    first = _versioned({"v": list(range(ROWS))}, 0, "V1")
    second = _versioned({"v": list(range(ROWS, 2 * ROWS))}, 1, "V2")
    return td.concat([first, second])


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(
    "projection",
    [
        lambda td: ((td.col("v") * 1).alias("v"),),
        lambda td: (td.col("v"), td.lit(1).alias("one")),
        lambda td: (td.col("v").cast(pl.Int64), td.col("v").sum().alias("total")),
        lambda td: (td.col("v"), td.int_range(td.len()).alias("position")),
    ],
    ids=["computed", "literal", "aggregate", "row numbers"],
)
def test_stacked_rows_keep_their_own_version_through_a_computed_select(
    projection, engine
):
    from tabsdatak.tableframe import functions as td

    got = _stacked().select(*projection(td))._lf.collect(engine=engine)
    assert got.height == 2 * ROWS
    wrong = got.filter((pl.col("v") < ROWS) != (pl.col(VERSION) == "V1"))
    assert wrong.height == 0


@pytest.mark.parametrize("engine", ENGINES)
def test_a_select_of_struct_fields_runs_and_restates_the_version(engine):
    from tabsdatak.tableframe import functions as td

    frame = _versioned({"pair": [{"x": 1, "y": 2}, {"x": 3, "y": 4}]}, 0, "V1")
    fields = td.col("pair").struct.field("x", "y")
    got = frame.select(fields)._lf.collect(engine=engine)
    assert got.select("x", "y").rows() == [(1, 2), (3, 4)]
    assert got[VERSION].unique().to_list() == ["V1"]


@pytest.mark.parametrize("engine", ENGINES)
def test_a_select_that_pairs_rows_of_two_orders_restates_the_version(engine):
    reordered = _stacked().select(
        "v", td.col("v").sort_by("v", descending=True).alias("w")
    )
    got = reordered._lf.collect(engine=engine)
    assert got.height == 2 * ROWS
    assert got[VERSION].n_unique() == 1


def test_an_expression_the_check_cannot_read_does_not_keep_the_rows(monkeypatch):
    from tabsdatak.tableframe._engine.column import selection

    def unreadable(expression):
        raise KeyError("function")

    monkeypatch.setattr(selection, "_operation", unreadable)
    assert not keeps_rows(["k", A.cum_sum()])


# Expressions built with the TableFrame API from these pieces, one or two
# operations deep, as a select keeps or restates the rows by looking at each
# operation and the operations right under it.
LEAVES = {
    "v": lambda: td.col("v"),
    "k": lambda: td.col("k"),
    "lit": lambda: td.lit(2),
    "row": lambda: td.int_range(td.len()),
    "len": lambda: td.len(),
}
IN_PLACE = {
    "abs": lambda e: e.abs(),
    "neg": lambda e: -e,
    "cast": lambda e: e.cast(pl.Float64),
    "clip": lambda e: e.clip(2, 8),
    "is_null": lambda e: e.is_null(),
    "fill_null": lambda e: e.fill_null(0),
    "is_in": lambda e: e.is_in([1, 2, 3]),
    "diff": lambda e: e.diff(),
    "rank": lambda e: e.rank(),
    "shift": lambda e: e.shift(1),
    "cum_sum": lambda e: e.cum_sum(),
    "forward_fill": lambda e: e.forward_fill(),
    "cum_sum_over": lambda e: e.cum_sum().over("k"),
}
REDUCING = {
    "sum": lambda e: e.sum(),
    "max": lambda e: e.max(),
    "first": lambda e: e.first(),
    "len": lambda e: e.len(),
}
GROUPED = {
    "sum_over": lambda e: e.sum().over("k"),
}
MOVING = {
    "sort_by": lambda e: e.sort_by("k", maintain_order=True),
}
TWO_INPUTS = {
    "plus": lambda a, b: a + b,
    "times": lambda a, b: a * b,
    "greater": lambda a, b: a > b,
    "when": lambda a, b: td.when(a > 3).then(a).otherwise(b),
    "coalesce": lambda a, b: td.coalesce(a, b),
    "struct": lambda a, b: td.struct(a.alias("a"), b.alias("b")),
    "concat_list": lambda a, b: td.concat_list(a, b),
    "any_horizontal": lambda a, b: td.any_horizontal(a > 3, b > 3),
    "all_horizontal": lambda a, b: td.all_horizontal(a > 3, b > 3),
}


def _one_input() -> dict:
    return IN_PLACE | REDUCING | GROUPED | MOVING


def _moves(operation: str, inner: bool) -> bool:
    return operation in MOVING or (operation in IN_PLACE and inner)


def _equivalence_cases() -> dict:
    cases = {name: (leaf, False) for name, leaf in LEAVES.items()}
    for (name, apply), (leaf_name, leaf) in itertools.product(
        _one_input().items(), LEAVES.items()
    ):
        cases[f"{name}({leaf_name})"] = (
            lambda apply=apply, leaf=leaf: apply(leaf()),
            _moves(name, False),
        )
    one_level = dict(cases)
    for (outer, apply), (inner, (build, moves)) in itertools.product(
        _one_input().items(), one_level.items()
    ):
        if inner.endswith("(v)"):
            cases[f"{outer}({inner})"] = (
                lambda apply=apply, build=build: apply(build()),
                _moves(outer, moves),
            )
    for (name, combine), (inner, (build, moves)) in itertools.product(
        TWO_INPUTS.items(), one_level.items()
    ):
        cases[f"{name}({inner}, k)"] = (
            lambda combine=combine, build=build: combine(build(), td.col("k")),
            moves,
        )
        cases[f"{name}(v, {inner})"] = (
            lambda combine=combine, build=build: combine(td.col("v"), build()),
            moves,
        )
    return {"argvalues": list(cases.values()), "ids": list(cases)}


def _keyed_stack() -> TableFrame:
    first = _versioned(
        {"v": [5, 3, None, 9, 1, 7], "k": [1, 2, 1, 2, 1, 2]}, 0, "V1"
    )
    second = _versioned({"v": [4, None, 8, 2, 6], "k": [2, 1, 2, 1, 1]}, 1, "V2")
    return td.concat([first, second])


def _keyed_versions_by_key() -> pl.Series:
    """The versions of _keyed_stack's rows in the order sort_by("k",
    maintain_order=True) puts them, which the frame takes when that sort runs
    on it first."""
    return (
        pl
        .DataFrame({
            "k": [1, 2, 1, 2, 1, 2, 2, 1, 2, 1, 1],
            VERSION: ["V1"] * 6 + ["V2"] * 5,
        })
        .sort("k", maintain_order=True)
        .get_column(VERSION)
    )


def _collected(frame: TableFrame, engine: str) -> pl.DataFrame:
    got = frame._lf.collect(engine=engine).drop("$td.id")
    return got.select(sorted(got.columns))


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(("build", "moves"), **_equivalence_cases())
def test_a_computed_select_matches_computing_the_column_and_selecting_it(
    build, moves, engine
):
    try:
        expected = _collected(
            _keyed_stack().with_columns(x=build()).select("x"), engine
        )
    except pl.exceptions.PolarsError:
        with pytest.raises(pl.exceptions.PolarsError):
            _collected(_keyed_stack().select(x=build()), engine)
        return
    got = _collected(_keyed_stack().select(x=build()), engine)
    if got.height != expected.height:
        assert got.height == 1
    elif moves:
        assert got["x"].equals(expected["x"], null_equal=True)
        restated = got[VERSION].n_unique() == 1
        assert restated or got[VERSION].equals(_keyed_versions_by_key())
    else:
        assert got.equals(expected, null_equal=True)


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("periods", [1, -1])
def test_a_select_of_a_diff_that_drops_rows_keeps_each_remaining_rows_version(
    periods, engine
):
    from tabsdatak.tableframe import functions as td

    expression = td.col("v").diff(periods, null_behavior="drop").alias("d")
    got = _stacked().select(expression)._lf.collect(engine=engine)
    expected = pl.DataFrame({"v": list(range(2 * ROWS))}).select(
        pl.col("v").diff(periods, null_behavior="drop").alias("d")
    )
    assert got["d"].equals(expected["d"])
    remaining = range(1, 2 * ROWS) if periods > 0 else range(2 * ROWS - 1)
    versions = ["V1" if row < ROWS else "V2" for row in remaining]
    assert got[VERSION].to_list() == versions


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(
    "expression",
    [
        lambda td: td.col("v").shift(1, fill_value=0).alias("x"),
        lambda td: td.concat_list("v", "v").list.eval(td.element() + 1).alias("x"),
    ],
    ids=["shift with a fill value", "list eval"],
)
def test_stacked_rows_keep_their_own_version_through_a_select_of(expression, engine):
    from tabsdatak.tableframe import functions as td

    got = _stacked().select("v", expression(td))._lf.collect(engine=engine)
    assert got.height == 2 * ROWS
    wrong = got.filter((pl.col("v") < ROWS) != (pl.col(VERSION) == "V1"))
    assert wrong.height == 0


@pytest.mark.parametrize("engine", ENGINES)
def test_stacked_rows_keep_their_own_read_and_created_versions_through_a_select(
    engine,
):
    from tabsdatak.tableframe import functions as td

    projection = (td.col("v"), (td.col("v") * 2).alias("double"), td.lit(1))
    got = _stacked().select(*projection)._lf.collect(engine=engine)
    first = pl.col("v") < ROWS
    for column, prefix in (("$td.ver.logical", "L"), ("$td.ver.created", "C")):
        expected = (
            pl.when(first).then(pl.lit(f"{prefix}V1")).otherwise(pl.lit(f"{prefix}V2"))
        )
        assert got[column].null_count() == 0, column
        assert got.filter(pl.col(column) != expected).height == 0, column


def _moving_data() -> pl.LazyFrame:
    return pl.LazyFrame({
        "v": [5, 3, None, 9, 1, 7, 4, None, 8, 2],
        "k": [1, 2, 1, 2, 1, 2, 2, 1, 2, 1],
        "row": list(range(10)),
    })


V = pl.col("v")
MOVED_FIRST = {
    "filter": ([V.filter(pl.col("k") == 1)], lambda lf: lf.filter(pl.col("k") == 1)),
    "slice": ([V.slice(2, 5)], lambda lf: lf.slice(2, 5)),
    "head": ([V.head(3)], lambda lf: lf.head(3)),
    "tail": ([V.tail(3)], lambda lf: lf.tail(3)),
    "slice from the end": ([V.slice(-4, 2)], lambda lf: lf.slice(-4, 2)),
    "sort": ([V.sort()], lambda lf: lf.sort("v")),
    "sort descending, nulls last": (
        [V.sort(descending=True, nulls_last=True)],
        lambda lf: lf.sort("v", descending=True, nulls_last=True),
    ),
    "sort_by": (
        [V.sort_by("k", maintain_order=True)],
        lambda lf: lf.sort("k", maintain_order=True),
    ),
    "reverse": ([V.reverse()], lambda lf: lf.reverse()),
    "drop_nulls": ([V.drop_nulls()], lambda lf: lf.drop_nulls("v")),
    "diff dropping the first rows": (
        [V.diff(2, null_behavior="drop")],
        lambda lf: lf.slice(2),
    ),
    "diff dropping the last row": (
        [V.diff(-1, null_behavior="drop")],
        lambda lf: lf.head(9),
    ),
    "operation on a filter": (
        [(V.filter(pl.col("k") == 1) * -1).abs()],
        lambda lf: lf.filter(pl.col("k") == 1),
    ),
    "previous row of a sort": (
        [V.sort(nulls_last=True).shift(1)],
        lambda lf: lf.sort("v", nulls_last=True),
    ),
    "the same filter twice": (
        [V.filter(pl.col("k") == 2), (pl.col("k") * 10).filter(pl.col("k") == 2)],
        lambda lf: lf.filter(pl.col("k") == 2),
    ),
    "diffs dropping the same rows": (
        [V.diff(1, null_behavior="drop"), pl.col("k").diff(1, null_behavior="drop")],
        lambda lf: lf.slice(1),
    ),
    "single values beside a filter": (
        [
            V.filter(pl.col("k") == 1) - V.mean(),
            V.sum().alias("total"),
            pl.len().alias("rows"),
            pl.lit(1).alias("one"),
        ],
        lambda lf: lf.filter(pl.col("k") == 1),
    ),
    "a filter inside a single value": (
        [V.sort(), V.filter(pl.col("k") == 1).sum().alias("ones")],
        lambda lf: lf.sort("v"),
    ),
}

NOT_MOVED_FIRST = {
    "column beside a sort": [pl.col("k"), V.sort()],
    "column plus its sort": [V + V.sort()],
    "sorts of different columns": [V.sort(), pl.col("k").sort()],
    "sort beside a reverse": [V.sort(), pl.col("k").reverse()],
    "different filters": [
        V.filter(pl.col("k") == 1),
        pl.col("k").filter(pl.col("row") < 5),
    ],
    "a filter then a sort": [V.filter(pl.col("k") == 1).sort()],
    "window sort": [V.sort().over("k")],
    "sort of a wildcard": [pl.all().sort()],
    "explode": [pl.concat_list("v", "k").explode()],
    "unique": [V.unique()],
    "sort limited to the first rows": [V.top_k(3)],
    "slice to a computed length": [V.slice(0, pl.len() - 2)],
    "nothing moved": [V.sum()],
}


@pytest.mark.parametrize(("expressions", "order"), **_named(MOVED_FIRST))
def test_a_select_that_moves_rows_one_way_runs_as_that_move_first(expressions, order):
    data = _moving_data()
    selected = data.select(*expressions)
    frame, outputs = move_rows_first(data, expressions, selected.collect_schema())
    got = frame.select(*outputs, "row").collect()
    expected = selected.collect()
    assert got.drop("row").equals(expected, null_equal=True)
    assert got["row"].equals(order(data).collect()["row"])


@pytest.mark.parametrize("expressions", **_named(NOT_MOVED_FIRST))
def test_a_select_that_moves_rows_more_than_one_way_is_not_moved_first(
    expressions,
):
    data = _moving_data()
    schema = data.select(*expressions).collect_schema()
    assert move_rows_first(data, expressions, schema) is None


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize(
    "projection",
    [
        lambda td: (td.col("v").filter(td.col("v") % 3 == 0),),
        lambda td: (td.col("v").slice(ROWS - 250, 500),),
        lambda td: (td.col("v").sort_by("v", descending=True),),
        lambda td: (
            td.col("v").filter(td.col("v") % 2 == 0),
            (td.col("v").filter(td.col("v") % 2 == 0) - td.col("v").mean()).alias("c"),
            td.col("v").sum().alias("total"),
            td.lit(1).alias("one"),
        ),
        lambda td: (
            td.col("v").sort_by("v", descending=True),
            td.col("v").sort_by("v", descending=True).shift(1).alias("previous"),
        ),
    ],
    ids=["filter", "slice", "sort_by", "single values beside", "shift of a sort_by"],
)
def test_stacked_rows_keep_their_own_version_through_a_select_that_moves_them(
    projection, engine
):
    from tabsdatak.tableframe import functions as td

    expressions = projection(td)
    got = _stacked().select(*expressions)._lf.collect(engine=engine)
    plain = pl.DataFrame({"v": list(range(2 * ROWS))})
    expected = plain.select(*(unwrap(expression) for expression in expressions))
    assert got.select(expected.columns).equals(expected, null_equal=True)
    assert got[VERSION].n_unique() == 2
    wrong = got.filter((pl.col("v") < ROWS) != (pl.col(VERSION) == "V1"))
    assert wrong.height == 0


# What the move takes from polars: one of these failing after a polars upgrade
# names the part of moving.py to bring up to date.
SORT_OPTIONS = {
    "descending": True,
    "nulls_last": True,
    "multithreaded": True,
    "maintain_order": False,
    "limit": None,
}
SORT_BY_OPTIONS = {
    "descending": [True, False],
    "nulls_last": [False, True],
    "multithreaded": True,
    "maintain_order": True,
    "limit": None,
}
COLUMN_V = {"Column": "v"}
COLUMN_K = {"Column": "k"}
ENCODINGS = {
    "filter": (V.filter(pl.col("k")), "Filter", COLUMN_V, [COLUMN_K], {}),
    "slice": (V.slice(2, 5), "Slice", COLUMN_V, [], {"offset": 2, "length": 5}),
    "slice to the end": (
        V.slice(-3),
        "Slice",
        COLUMN_V,
        [],
        {"offset": -3, "length": None},
    ),
    "head": (V.head(4), "Slice", COLUMN_V, [], {"offset": 0, "length": 4}),
    "tail": (V.tail(4), "Slice", COLUMN_V, [], {"offset": -4, "length": 4}),
    "sort": (
        V.sort(descending=True, nulls_last=True),
        "Sort",
        COLUMN_V,
        [],
        SORT_OPTIONS,
    ),
    "sort_by": (
        V.sort_by(
            "k",
            "v",
            descending=[True, False],
            nulls_last=[False, True],
            maintain_order=True,
        ),
        "SortBy",
        COLUMN_V,
        [COLUMN_K, COLUMN_V],
        SORT_BY_OPTIONS,
    ),
    "reverse": (V.reverse(), "Reverse", COLUMN_V, [], {}),
    "drop_nulls": (V.drop_nulls(), "DropNulls", COLUMN_V, [], {}),
    "diff dropping rows": (
        V.diff(-2, null_behavior="drop"),
        "Diff",
        COLUMN_V,
        [],
        {"periods": -2},
    ),
}


@pytest.mark.parametrize(
    ("expression", "kind", "source", "keys", "options"), **_named(ENCODINGS)
)
def test_polars_serializes_each_row_operation_as_the_move_reads_it(
    expression, kind, source, keys, options
):
    move = _move_of(_tree(expression))
    assert (move.kind, move.source, move.keys, move.options) == (
        kind,
        source,
        keys,
        options,
    )


def test_a_diff_that_keeps_its_rows_is_not_a_move():
    assert _move_of(_tree(V.diff(2))) is None
    assert _move_of(_tree(V.shift(1))) is None


@pytest.mark.parametrize(
    ("calls", "moved", "warned"),
    [(30, True, False), (36, True, True), (60, False, True)],
    ids=["shallow", "close to the limit", "past the limit"],
)
def test_a_move_warns_of_an_expression_polars_is_close_to_not_reading_back(
    calls, moved, warned, caplog
):
    data = _moving_data()
    expression = _calls(calls, V.sort())
    selected = data.select(expression).collect_schema()
    assert (move_rows_first(data, [expression], selected) is not None) == moved
    assert len(caplog.records) == warned
    assert all(str(READ_BACK_DEPTH) in r.getMessage() for r in caplog.records)


def test_a_move_does_not_warn_of_a_deep_single_value_it_does_not_read_back(caplog):
    data = _moving_data()
    expressions = [V.sort(), _calls(60, V.sum()).alias("total")]
    selected = data.select(*expressions).collect_schema()
    assert move_rows_first(data, expressions, selected) is not None
    assert not caplog.records


def test_a_select_warns_once_of_a_deep_expression_the_check_and_the_move_read(caplog):
    data = _moving_data()
    expression = _calls(60, pl.int_range(pl.len()).sort())
    assert not keeps_rows([expression])
    assert move_rows_first(data, [expression], pl.Schema({"literal": pl.Int64})) is None
    assert len(caplog.records) == 1


FIELDS = {
    "filter": (V.filter(pl.col("k")), "Filter", {"input", "by"}),
    "slice": (V.slice(2, 5), "Slice", {"input", "offset", "length"}),
    "sort": (V.sort(), "Sort", {"expr", "options"}),
    "sort_by": (V.sort_by("k"), "SortBy", {"expr", "by", "sort_options"}),
    "reverse": (V.reverse(), "Function", {"input", "function"}),
    "drop_nulls": (V.drop_nulls(), "Function", {"input", "function"}),
    "diff dropping rows": (
        V.diff(1, null_behavior="drop"),
        "Function",
        {"input", "function"},
    ),
}
READING = {
    "column": V,
    "wildcard": pl.all(),
    "column by index": pl.nth(0),
    "first column": pl.first(),
    "row count": pl.len(),
    "aggregate": V.sum() + 1,
}
CONSTANT = {
    "literal": pl.lit(1),
    "literal operation": pl.lit(1) + 2,
    "literal series": pl.lit(pl.Series([1, 2, 3])),
}


@pytest.mark.parametrize(("expression", "name", "fields"), **_named(FIELDS))
def test_polars_gives_each_row_operation_no_field_the_move_does_not_read(
    expression, name, fields
):
    tree = _tree(expression)
    assert list(tree) == [name]
    assert set(tree[name]) == fields


@pytest.mark.parametrize("expression", **_named(READING))
def test_polars_serializes_what_reads_the_frame_as_the_move_reads_it(expression):
    assert _reads(_tree(expression))


@pytest.mark.parametrize("expression", **_named(CONSTANT))
def test_polars_serializes_a_constant_as_reading_nothing(expression):
    assert not _reads(_tree(expression))


def test_a_select_that_moves_rows_is_moved_first_many_calls_deep():
    data = _moving_data()
    nested = functools.reduce(
        lambda inner, _: inner.abs(), range(READ_BACK_CALLS), V.sort()
    )
    assert move_rows_first(data, [nested], data.select(nested).collect_schema())


# A select never runs where polars would fail it, and never gives other values
# than polars does: moving the rows first only changes the system columns.
DIFFERENTIAL = {
    "filter": lambda td: [td.col("v").filter(td.col("k") == 1)],
    "same filter twice": lambda td: [
        td.col("v").filter(td.col("k") == 1),
        (td.col("k") * 2).filter(td.col("k") == 1).alias("w"),
    ],
    "different filters of one length": lambda td: [
        td.col("v").filter(td.col("k") == 1),
        td.col("k").filter(td.col("v").is_not_null()).slice(0, 6).alias("w"),
    ],
    "different filters of two lengths": lambda td: [
        td.col("v").filter(td.col("k") == 1),
        td.col("k").filter(td.col("k") == 2).alias("w"),
    ],
    "filter beside a column": lambda td: [
        td.col("v").filter(td.col("k") == 1),
        td.col("k"),
    ],
    "filter beside a single value": lambda td: [
        td.col("v").filter(td.col("k") == 1),
        td.col("v").max().alias("top"),
    ],
    "diff dropping rows": lambda td: [td.col("v").diff(1, null_behavior="drop")],
    "diff dropping rows beside a column": lambda td: [
        td.col("v").diff(1, null_behavior="drop"),
        td.col("k"),
    ],
    "diffs dropping different rows": lambda td: [
        td.col("v").diff(1, null_behavior="drop"),
        td.col("k").diff(2, null_behavior="drop"),
    ],
    "slice": lambda td: [td.col("v").slice(2, 6)],
    "slices of two lengths": lambda td: [
        td.col("v").slice(2, 6),
        td.col("k").slice(2, 5),
    ],
    "slice past the rows": lambda td: [td.col("v").slice(50, 6)],
    "sort_by": lambda td: [td.col("v").sort_by("k", maintain_order=True)],
    "sort_by beside a column": lambda td: [
        td.col("v").sort_by("k", maintain_order=True),
        td.col("k"),
    ],
    "sort_by a missing column": lambda td: [td.col("v").sort_by("missing")],
    "filter of a missing column": lambda td: [
        td.col("missing").filter(td.col("k") == 1)
    ],
    "operation on a filter": lambda td: [
        (td.col("v").filter(td.col("k") == 1) + td.col("v").mean()).alias("w")
    ],
    "filter plus a column": lambda td: [
        (td.col("v").filter(td.col("k") == 1) + td.col("k")).alias("w")
    ],
}


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("projection", **_named(DIFFERENTIAL))
def test_a_select_gives_what_polars_gives_or_fails_as_polars_fails(
    projection, engine
):
    expressions = projection(td)
    plain = pl.DataFrame({
        "v": [5, 3, None, 9, 1, 7, 4, None, 8, 2, 6],
        "k": [1, 2, 1, 2, 1, 2, 2, 1, 2, 1, 1],
    })
    polars = [unwrap(expression) for expression in expressions]
    try:
        expected = plain.lazy().select(*polars).collect(engine=engine)
    except pl.exceptions.PolarsError:
        with pytest.raises(pl.exceptions.PolarsError):
            _keyed_stack().select(*expressions)._lf.collect(engine=engine)
        return
    got = _keyed_stack().select(*expressions)._lf.collect(engine=engine)
    assert got.select(expected.columns).equals(expected, null_equal=True)
