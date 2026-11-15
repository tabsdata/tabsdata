#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import re
from itertools import product

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tabsdatak.common._storage.landed import (
    OVERFLOW_COLUMN,
    ColumnsRuleError,
    apply_columns_rules,
    mismatch,
    serve,
)
from tabsdatak.spi import (
    ColumnsRule,
    CsvParseOptions,
    DropColumnsRule,
    FrameMetadata,
    PrefixColumnsRule,
    SourceFormat,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]

OVERFLOW_TYPE = pl.List(pl.String)


def csv_metadata(schema: dict[str, pl.DataType]) -> FrameMetadata:
    return FrameMetadata(
        schema=pl.Schema(schema),
        format=SourceFormat.CSV,
        typed=False,
        parsing=CsvParseOptions(decimal_comma=False),
    )


def landed(
    rows: dict[str, list], overflow: list[list[str | None] | None]
) -> pl.LazyFrame:
    return pl.LazyFrame(
        {**rows, OVERFLOW_COLUMN: overflow},
        schema={**{name: pl.String for name in rows}, OVERFLOW_COLUMN: OVERFLOW_TYPE},
    )


def test_the_extras_are_read_by_position_from_the_overflow_list():
    frame = landed({"a": ["1", "3", "6"]}, [None, ["5"], ["8", "9"]])
    metadata = csv_metadata({"a": pl.Int64, "column_1": pl.Int64, "column_2": pl.Int64})
    served = serve(frame, metadata).collect()
    assert served.to_dict(as_series=False) == {
        "a": [1, 3, 6],
        "column_1": [None, 5, 8],
        "column_2": [None, None, 9],
    }


def test_the_overflow_column_never_reaches_the_served_frame():
    frame = landed({"a": ["1"]}, [None])
    served = serve(frame, csv_metadata({"a": pl.Int64})).collect()
    assert served.columns == ["a"]


def test_an_extra_is_parsed_like_any_other_column():
    frame = landed({"a": ["x"]}, [["1,5"]])
    metadata = FrameMetadata(
        schema=pl.Schema({"a": pl.String, "column_1": pl.Float64}),
        format=SourceFormat.CSV,
        typed=False,
        parsing=CsvParseOptions(decimal_comma=True),
    )
    assert serve(frame, metadata).collect()["column_1"].to_list() == [1.5]


def test_data_without_an_overflow_column_is_served_as_before():
    frame = pl.LazyFrame({"a": ["1"], "b": ["x"]})
    metadata = csv_metadata({"a": pl.Int64, "b": pl.String})
    assert serve(frame, metadata).collect().to_dict(as_series=False) == {
        "a": [1],
        "b": ["x"],
    }


def test_the_header_columns_and_the_overflow_match_the_schema():
    actual = pl.Schema({"a": pl.String, OVERFLOW_COLUMN: OVERFLOW_TYPE})
    metadata = csv_metadata({"a": pl.Int64, "column_1": pl.Int64})
    assert mismatch(actual, metadata) is None


def test_an_extra_listed_before_a_header_column_is_a_mismatch():
    actual = pl.Schema({"a": pl.String, OVERFLOW_COLUMN: OVERFLOW_TYPE})
    metadata = csv_metadata({"column_1": pl.Int64, "a": pl.Int64})
    assert mismatch(actual, metadata) is not None


def test_a_missing_column_without_an_overflow_is_still_a_mismatch():
    actual = pl.Schema({"a": pl.String})
    metadata = csv_metadata({"a": pl.Int64, "b": pl.Int64})
    assert mismatch(actual, metadata) is not None


# --- columns rules ------------------------------------------------------------

FOREIGN = pl.LazyFrame(
    {
        "id": [1, 2],
        "name": ["a", None],
        "$td.id": ["x", "y"],
        "$td.ver.x": [7, 8],
        "@td.page": [3, 4],
        "@td.origin.file": ["f.csv", "g.csv"],
        "nested": [{"k": 1, "v": [1.5]}, None],
    },
    schema={
        "id": pl.Int64,
        "name": pl.String,
        "$td.id": pl.String,
        "$td.ver.x": pl.Int32,
        "@td.page": pl.UInt16,
        "@td.origin.file": pl.String,
        "nested": pl.Struct({"k": pl.Int8, "v": pl.List(pl.Float64)}),
    },
)
COLLIDING = FOREIGN.with_columns(pl.lit(0).alias("_r_@td.page"))
SPECIAL = pl.LazyFrame({
    "a.b": [1],
    "a+b": [2],
    "ID": [3],
    "id": [4],
    "$td.": [5],
    "@td": [6],
})

DROP_SYSTEM = DropColumnsRule(r"\$td\..*")
DROP_CONNECTOR = DropColumnsRule(r"@td\..*")
DROP_ORIGIN = DropColumnsRule(r"@td\.origin\..*")
DROP_PREFIXED = DropColumnsRule(r"_r_.*")
DROP_NOTHING = DropColumnsRule("no column has this name")
PREFIX_SYSTEM = PrefixColumnsRule(r"\$td\..*", "_s_")
PREFIX_CONNECTOR = PrefixColumnsRule(r"@td\..*", "_r_")
PREFIX_PREFIXED = PrefixColumnsRule(r"_r_.*", "_b_")
PREFIX_ALL = PrefixColumnsRule(".*", "_x_")

SHAPES = (
    DROP_SYSTEM,
    DROP_CONNECTOR,
    DROP_ORIGIN,
    DROP_PREFIXED,
    DROP_NOTHING,
    PREFIX_SYSTEM,
    PREFIX_CONNECTOR,
    PREFIX_PREFIXED,
    PREFIX_ALL,
)
CASCADES = [rules for length in range(4) for rules in product(SHAPES, repeat=length)]
FRAMES = {
    "foreign": FOREIGN,
    "no rows": FOREIGN.clear(),
    "no columns": pl.LazyFrame(),
    "colliding": COLLIDING,
    "special": SPECIAL,
}


def cascade(frame: pl.LazyFrame, rules: tuple[ColumnsRule, ...]) -> pl.LazyFrame:
    for rule in rules:
        names = frame.collect_schema().names()
        matching = [name for name in names if re.fullmatch(rule.pattern, name)]
        if isinstance(rule, DropColumnsRule):
            frame = frame.drop(matching)
        else:
            frame = frame.rename({name: f"{rule.prefix}{name}" for name in matching})
        frame.collect_schema()
    return frame


def names(frame: pl.LazyFrame) -> list[str]:
    return frame.collect_schema().names()


@pytest.mark.parametrize("frame", FRAMES.values(), ids=FRAMES.keys())
@pytest.mark.parametrize(
    "rules",
    CASCADES,
    ids=lambda rules: (
        " ".join(
            f"{type(rule).__name__[:-11].lower()}({rule.pattern})" for rule in rules
        )
        or "none"
    ),
)
def test_columns_rules_apply_as_their_literal_cascade(frame, rules):
    try:
        expected = cascade(frame, rules).collect()
    except pl.exceptions.DuplicateError:
        with pytest.raises(ColumnsRuleError):
            apply_columns_rules(frame, rules)
        return
    assert_frame_equal(apply_columns_rules(frame, rules).collect(), expected)


def test_a_frame_with_no_columns_rules_is_left_untouched():
    assert apply_columns_rules(FOREIGN, ()) is FOREIGN


@pytest.mark.parametrize(
    "rules, served",
    [
        (
            (DROP_SYSTEM, PREFIX_CONNECTOR),
            ["id", "name", "_r_@td.page", "_r_@td.origin.file", "nested"],
        ),
        (
            (PREFIX_CONNECTOR, PREFIX_PREFIXED),
            [
                "id",
                "name",
                "$td.id",
                "$td.ver.x",
                "_b__r_@td.page",
                "_b__r_@td.origin.file",
                "nested",
            ],
        ),
        (
            (PREFIX_CONNECTOR, DROP_PREFIXED),
            ["id", "name", "$td.id", "$td.ver.x", "nested"],
        ),
        (
            (DROP_CONNECTOR, PREFIX_CONNECTOR),
            ["id", "name", "$td.id", "$td.ver.x", "nested"],
        ),
        (
            (DROP_ORIGIN, PREFIX_CONNECTOR, DROP_SYSTEM),
            ["id", "name", "_r_@td.page", "nested"],
        ),
        (
            (DROP_NOTHING, DROP_NOTHING),
            [
                "id",
                "name",
                "$td.id",
                "$td.ver.x",
                "@td.page",
                "@td.origin.file",
                "nested",
            ],
        ),
        (
            (PREFIX_SYSTEM, DROP_SYSTEM),
            [
                "id",
                "name",
                "_s_$td.id",
                "_s_$td.ver.x",
                "@td.page",
                "@td.origin.file",
                "nested",
            ],
        ),
    ],
    ids=[
        "drop system, prefix connector",
        "prefix twice",
        "prefix then drop the prefixed",
        "drop then prefix the dropped",
        "drop part then prefix the rest",
        "match nothing",
        "a prefixed column is no longer matched",
    ],
)
def test_columns_rules_serve_the_columns_in_their_order(rules, served):
    assert names(apply_columns_rules(FOREIGN, rules)) == served


def test_columns_rules_keep_the_types_and_values_of_the_columns():
    served = apply_columns_rules(FOREIGN, (PREFIX_ALL,)).collect()
    original = FOREIGN.collect()
    assert served.columns == [f"_x_{name}" for name in original.columns]
    assert served.dtypes == original.dtypes
    assert served.rename(dict(zip(served.columns, original.columns))).equals(original)


@pytest.mark.parametrize(
    "rule, served",
    [
        (DropColumnsRule("id"), ["a.b", "a+b", "ID", "$td.", "@td"]),
        (DropColumnsRule("a.b"), ["ID", "id", "$td.", "@td"]),
        (DropColumnsRule(r"a\.b"), ["a+b", "ID", "id", "$td.", "@td"]),
        (DropColumnsRule(r"a\+b"), ["a.b", "ID", "id", "$td.", "@td"]),
        (DropColumnsRule(r"\$td\..*"), ["a.b", "a+b", "ID", "id", "@td"]),
        (DropColumnsRule(r"@td\..*"), ["a.b", "a+b", "ID", "id", "$td.", "@td"]),
        (DropColumnsRule("(?i)id"), ["a.b", "a+b", "$td.", "@td"]),
    ],
    ids=[
        "case",
        "dot is any character",
        "escaped dot",
        "escaped plus",
        "system prefix",
        "connector prefix",
        "flags",
    ],
)
def test_a_columns_rule_matches_the_whole_name_as_written(rule, served):
    assert names(apply_columns_rules(SPECIAL, (rule,))) == served


def test_a_rename_onto_an_existing_column_is_refused():
    with pytest.raises(ColumnsRuleError, match="_r_@td.page"):
        apply_columns_rules(COLLIDING, (PREFIX_CONNECTOR,))


def test_a_rename_onto_a_column_a_later_rule_drops_is_still_refused():
    with pytest.raises(ColumnsRuleError):
        apply_columns_rules(COLLIDING, (PREFIX_CONNECTOR, DROP_PREFIXED))


def test_columns_rules_add_a_single_step_to_the_plan():
    one = apply_columns_rules(FOREIGN, (DROP_NOTHING,)).explain()
    many = apply_columns_rules(FOREIGN, SHAPES[:5] * 4).explain()
    assert len(many.splitlines()) == len(one.splitlines())
