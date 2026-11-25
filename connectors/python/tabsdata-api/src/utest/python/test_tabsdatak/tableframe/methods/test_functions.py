#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame, functions as td
from tabsdatak.tableframe._engine.column.meta import add_meta_columns
from tabsdatak.tableframe._engine.taxonomy.frame import CreationMode
from tabsdatak.tableframe.expr import Expr

pytestmark = pytest.mark.tableframe

FILE = "@td.file"
USER = ["a", "k_1", "b"]
PUBLIC = [*USER, FILE]
DATA = {"a": [1, None, 3], "k_1": [5, 6, None], "b": [7, 8, 9]}


def _frame() -> TableFrame:
    data = add_meta_columns(pl.LazyFrame(DATA), {"file": "part.csv"})
    return TableFrame._build(data, CreationMode.RAW, idx=0)


def _values(expression: Expr, frame: TableFrame | None = None) -> list:
    frame = frame or _frame()
    return frame.select(expression.alias("out"))._to_polars_df()["out"].to_list()


def _fields(expression: Expr) -> list[str]:
    schema = _frame().with_columns(expression.alias("out"))._lf.collect_schema()
    return [field.name for field in schema["out"].fields]


def test_coalesce_takes_the_first_value_that_is_not_null():
    assert _values(td.coalesce("a", "k_1")) == [1, 6, 3]
    assert _values(td.coalesce(["k_1", "a"])) == [5, 6, 3]
    assert _values(td.coalesce("k_1", td.lit(0))) == [5, 6, 0]
    assert _values(td.coalesce(td.col("a") * 2, td.lit(0))) == [2, 0, 6]


def test_struct_combines_columns_into_fields():
    assert _values(td.struct("a", "b")) == [
        {"a": 1, "b": 7},
        {"a": None, "b": 8},
        {"a": 3, "b": 9},
    ]
    assert _fields(td.struct(["a", "b"])) == ["a", "b"]
    assert _fields(td.struct(double=td.col("b") * 2, key="k_1")) == ["double", "key"]


def test_struct_casts_its_fields_to_a_schema():
    schema = {"a": pl.Float64, "b": pl.String}
    frame = _frame().with_columns(td.struct("a", "b", schema=schema).alias("out"))
    fields = frame._lf.collect_schema()["out"].fields
    assert [field.dtype for field in fields] == [pl.Float64, pl.String]


def test_concat_list_combines_columns_into_a_list():
    assert _values(td.concat_list("a", "b")) == [[1, 7], [None, 8], [3, 9]]
    assert _values(td.concat_list(["b", "a"]))[0] == [7, 1]
    assert _values(td.concat_list("b", td.col("b") * 2))[0] == [7, 14]


def test_any_horizontal_and_all_horizontal_reduce_each_row():
    conditions = (td.col("a") > 1, td.col("b") > 7)
    assert _values(td.any_horizontal(*conditions)) == [False, True, True]
    assert _values(td.all_horizontal(*conditions)) == [False, None, True]
    assert _values(td.any_horizontal(td.col("*").is_null())) == [False, True, True]


def test_len_counts_the_rows_and_int_range_numbers_them():
    assert _values(td.len()) == [3]
    assert _values(td.int_range(td.len())) == [0, 1, 2]
    assert _values(td.int_range(1, 7, 2)) == [1, 3, 5]
    frame = _frame().select("b", position=td.int_range(td.len(), dtype=pl.Int32))
    assert frame._lf.collect_schema()["position"] == pl.Int32
    counted = _frame().group_by(td.col("a").is_null().alias("missing")).agg(td.len())
    assert sorted(counted._to_polars_df().rows()) == [(False, 2), (True, 1)]


def test_all_selects_the_user_and_meta_columns():
    selected = _frame().select(td.all())
    assert selected._to_polars_lf().collect_schema().names() == PUBLIC


def test_all_with_names_reduces_boolean_columns():
    frame = _frame().with_columns(
        (td.col("b") > 0).alias("positive"), (td.col("a") > 1).alias("large")
    )
    assert frame.select(td.all("positive", "large"))._to_polars_df().rows() == [
        (True, False)
    ]
    kept = frame.select(td.all("large", ignore_nulls=False))._to_polars_df().rows()
    assert kept == [(False,)]


@pytest.mark.parametrize(
    "combined",
    [
        lambda: td.struct("*"),
        lambda: td.struct(td.all()),
        lambda: td.struct(td.col("*")),
        lambda: td.struct("^.*$"),
        lambda: td.struct(["^.*$"]),
        lambda: td.struct(whole="*").struct.field("whole")
        if hasattr(Expr, "struct")
        else td.struct("*"),
    ],
    ids=["wildcard", "all", "col", "regex", "listed regex", "named wildcard"],
)
def test_a_struct_of_a_pattern_leaves_out_the_internal_columns(combined):
    assert _fields(combined()) == PUBLIC


def test_a_pattern_given_as_a_string_leaves_out_the_internal_columns():
    plain = TableFrame.from_dict(DATA)
    assert _values(td.coalesce("*"), plain) == [1, 6, 3]
    assert _values(td.concat_list("^.*$"), plain) == [
        [1, 5, 7],
        [None, 6, 8],
        [3, None, 9],
    ]
    assert _values(td.any_horizontal(td.col("^(a|k_1)$").is_null()), plain) == [
        False,
        True,
        True,
    ]


@pytest.mark.parametrize(
    "eager",
    [
        lambda: td.struct("a", eager=True),
        lambda: td.coalesce("a", "b", eager=True),
        lambda: td.int_range(3, eager=True),
    ],
    ids=["struct", "coalesce", "int_range"],
)
def test_the_functions_are_lazy_only(eager):
    with pytest.raises(TypeError):
        eager()


def test_element_stands_for_the_items_of_a_list():
    assert isinstance(td.element(), Expr)
    frame = TableFrame.from_polars(pl.LazyFrame({"items": [[1, 2], [3]]}))
    doubled = frame._lf.select(pl.col("items").list.eval(td.element()._inner * 2))
    assert doubled.collect()["items"].to_list() == [[2, 4], [6]]
