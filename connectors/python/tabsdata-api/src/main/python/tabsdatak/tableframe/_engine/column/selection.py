#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import io
import json
import logging
from enum import Enum
from typing import TYPE_CHECKING, Callable

from tabsdatak.tableframe._engine.taxonomy.column import ColumnKind

if TYPE_CHECKING:
    import polars as pl_

    from tabsdatak.tableframe._engine.column.registry import Registry as Registry_

logger = logging.getLogger(__name__)


def keep_system_columns(
    call: Callable[[pl_.LazyFrame], pl_.LazyFrame],
    lazyframe: pl_.LazyFrame,
    params: dict,
    registry: Registry_,
) -> tuple[pl_.LazyFrame, list[str]]:
    """Run a select, keeping the system columns it would drop when it keeps the
    rows: a select whose row i is still input row i leaves every row as it was,
    so each row keeps its own system columns (a stacked frame's rows keep their
    own version). A select whose expressions all move or drop the rows the same
    way (a filter, a sort, a slice) runs as that row operation on the whole
    frame first, so the system columns move with their rows: a select may move
    the rows, where with_columns never does, so the same expression leaves the
    system columns of with_columns where they were. Returns the result
    and the system columns it still lacks, which any other select may change,
    reorder or reduce, so they are regenerated."""
    from tabsdatak.tableframe._engine.column.moving import move_rows_first

    selected = call(lazyframe)
    schema = selected.collect_schema()
    dropped = [
        name
        for name in lazyframe.collect_schema().names()
        if registry.kind_of(name) is ColumnKind.INTERNAL and name not in schema
    ]
    if not dropped:
        return selected, []
    expressions = projection(params)
    if keeps_rows(expressions):
        return lazyframe.select(*expressions, *dropped), []
    moved = move_rows_first(lazyframe, expressions, schema)
    if moved is not None:
        frame, outputs = moved
        return frame.select(*outputs, *dropped), []
    return selected, dropped


def projection(params: dict) -> list:
    """A select's expressions: the positional ones, lists flattened, and the
    named ones aliased."""
    return [
        *_flatten(params["exprs"]),
        *(_named(name, value) for name, value in params["named"].items()),
    ]


def hide_internal_columns(selection: pl_.Expr, names: tuple) -> pl_.Expr:
    """``selection`` without the internal columns when ``names`` pick columns by
    pattern (a wildcard, a regular expression or a data type), so a frame-wide
    expression never reaches them. Columns named one by one, internal ones
    included, are kept as named."""
    import re

    from tabsdatak.tableframe._engine.constant.column.prefixes import (
        TD_SYSTEM_COLUMN_PREFIX,
    )

    if not _by_pattern(names):
        return selection
    return selection.exclude(f"^{re.escape(TD_SYSTEM_COLUMN_PREFIX)}.*$")


def hide_internal_patterns(columns: tuple) -> tuple:
    """``columns`` with every name pattern (a wildcard or a regular expression)
    turned into a selection without the internal columns, so dropping by pattern
    never drops them. Columns named one by one are kept as named."""
    import polars as pl

    narrowed: list = []
    for column in columns:
        if isinstance(column, (list, tuple)):
            narrowed += hide_internal_patterns(column)
        elif isinstance(column, str) and _by_pattern((column,)):
            narrowed.append(hide_internal_columns(pl.col(column), (column,)))
        else:
            narrowed.append(column)
    return tuple(narrowed)


def _by_pattern(names) -> bool:
    for name in names:
        if isinstance(name, (list, tuple)):
            if _by_pattern(name):
                return True
        elif not isinstance(name, str):
            return True
        elif name == "*" or (name.startswith("^") and name.endswith("$")):
            return True
    return False


def keeps_rows(expressions: list) -> bool:
    """Whether a select of these expressions leaves every row in place: each
    one gives row i a value of input row i, or one value repeated on every row,
    and at least one of them spans the rows (a select of single values alone
    reduces the frame to one row)."""
    kinds = [_alignment(expression, warn_when_deep=True) for expression in expressions]
    return _Alignment.ROWS in kinds and _Alignment.NONE not in kinds


class _Alignment(Enum):
    ROWS = "rows"
    VALUE = "value"
    NONE = "none"


# Polars operations that read other rows yet give each row its own result, by
# the name polars serializes them with: its metadata tells an elementwise
# operation from the rest, not these from the ones that reorder rows (sort,
# reverse, shuffle).
_POSITIONAL = frozenset({
    "CumCount",
    "CumMax",
    "CumMin",
    "CumProd",
    "CumSum",
    "Diff.Ignore",
    "EwmMean",
    "EwmMeanBy",
    "EwmStd",
    "EwmVar",
    "FillNullWithStrategy",
    "Interpolate",
    "InterpolateBy",
    "Boolean.IsDuplicated",
    "Boolean.IsFirstDistinct",
    "Boolean.IsLastDistinct",
    "Boolean.IsUnique",
    "PctChange",
    "PeakMax",
    "PeakMin",
    "RLEID",
    "Rank",
    "RollingExpr",
    "RollingExprBy",
    "Shift",
    "ShiftAndFill",
})
# Operations polars serializes under one name for several behaviours, told
# apart by the variant that follows it: diff(null_behavior="drop") leaves out
# the rows it has no difference for, and the boolean functions include
# aggregations.
_NAMED_BY_VARIANT = frozenset({"Boolean", "Diff"})
# A rename carries the metadata of what it renames, so it says nothing itself.
_RENAMES = frozenset({"Alias", "KeepName", "RenameAlias"})
_SELECTOR = "Selector"
_EVALUATION = "Eval"
_EVALUATIONS = frozenset({"List", "ListAgg", "Array", "ArrayAgg", "Cumulative"})
_RANGE = "IntRange"
_WINDOW = "Over"
_WINDOWS_TO_ROWS = frozenset({"GroupsToRows", "Join"})
# The deepest nesting of the form polars serializes an expression in that
# polars 2.1.0 reads back: some forty chained calls, or sixty binary operations
# or when branches.
READ_BACK_DEPTH = 127
DEEP = READ_BACK_DEPTH * 4 // 5


def _alignment(expression, warn_when_deep: bool = False) -> _Alignment:
    import polars as pl

    if isinstance(expression, str):
        return _Alignment.ROWS
    if not isinstance(expression, pl.Expr):
        return _Alignment.NONE
    if expression.meta.is_column_selection(allow_aliasing=True):
        return _Alignment.ROWS
    try:
        structure = _with_placeholder_columns(expression, warn_when_deep)
        # Polars panics on the rest of the metadata of an expression it has to
        # expand into several outputs for another reason (struct fields).
        if structure.meta.has_multiple_outputs():
            return _Alignment.NONE
        return _aligned(structure)
    # The check reads the form polars serializes expressions in, which may
    # change from one polars version to the next: what it cannot read keeps
    # the rows out, as any operation it does not recognize does.
    except Exception:
        return _Alignment.NONE


def _with_placeholder_columns(
    expression: pl_.Expr, warn_when_deep: bool = False
) -> pl_.Expr:
    """The expression with a placeholder column in place of each selector
    (a wildcard, a regular expression, a data type) and of each numbering of
    the rows, and each evaluation replaced by its input. Polars reads its
    metadata without the schema, which it would need to expand a selector into
    columns or to type an evaluation's elements, so it raises on either inside
    an operation; and it counts a range as changing the length of whatever
    holds it, though one that numbers the rows gives row i the value for row i,
    as a column does. An evaluation runs inside each row's own list, or over
    the rows up to each one, so its rows keep their place as its input's do.
    Whether rows keep their place depends on the operations alone, not on the
    columns they run on.

    An expression with none of these is returned as it is: polars cannot read
    back one nested some eighty operations deep, and parsing a literal of a
    million values takes a second."""
    import polars as pl

    text = expression.meta.serialize(format="json")
    if not needs_placeholders(text):
        return expression
    node = _placeholders(parsed(text, warn_when_deep))
    return pl.Expr.deserialize(io.StringIO(json.dumps(node)), format="json")


def needs_placeholders(text: str) -> bool:
    return any(f'"{name}"' in text for name in (_SELECTOR, _RANGE, _EVALUATION))


def parsed(text: str, warn_when_deep: bool = False):
    """A serialized expression as a tree, with a warning in the log, when asked
    for, for one polars is close to not reading back, or no longer does: past
    that depth the select's rows do not keep their own system columns."""
    try:
        node = json.loads(text)
    except RecursionError:
        if warn_when_deep:
            logger.warning(
                "A select holds an expression nested too deep to be read: polars"
                " reads back %d levels at most, so the rows of this select do not"
                " keep their own system columns, which are restated for the whole"
                " frame.",
                READ_BACK_DEPTH,
            )
        raise
    if warn_when_deep and (depth := _depth(node)) > DEEP:
        logger.warning(
            "A select holds an expression nested %d levels deep in the form"
            " polars serializes it in, and polars reads back %d at most: past"
            " that, the rows of the select do not keep their own system columns,"
            " which are restated for the whole frame.",
            depth,
            READ_BACK_DEPTH,
        )
    return node


def _depth(node) -> int:
    deepest = 0
    pending = [(node, 0)]
    while pending:
        value, level = pending.pop()
        if isinstance(value, dict):
            value = list(value.values())
        if isinstance(value, list) and value:
            pending.extend((child, level + 1) for child in value)
        else:
            deepest = max(deepest, level + isinstance(value, list))
    return deepest


def _placeholders(node):
    if isinstance(node, dict):
        if list(node) == [_SELECTOR] or _numbers_rows(node):
            return {"Column": ""}
        if _evaluates(node):
            return _placeholders(node[_EVALUATION]["expr"])
        return {key: _placeholders(value) for key, value in node.items()}
    if isinstance(node, list):
        return [_placeholders(value) for value in node]
    return node


def _evaluates(node: dict) -> bool:
    """Whether a serialized expression is an evaluation that gives each row
    its own result: list.eval and arr.eval, the aggregations polars runs as
    one (list.any, list.n_unique, arr.any), and cumulative_eval."""
    body = node.get(_EVALUATION)
    if not isinstance(body, dict):
        return False
    variant = body.get("variant")
    if isinstance(variant, dict):
        variant = next(iter(variant), None)
    return variant in _EVALUATIONS


def _numbers_rows(node: dict) -> bool:
    """Whether a serialized expression numbers the rows by position:
    int_range(len()), or int_range(k, len() + k), in steps of one. Any other
    range may be shorter or longer than the frame."""
    body = node.get("Function")
    if not isinstance(body, dict) or not isinstance(body.get("function"), dict):
        return False
    int_range = body["function"].get("Range")
    if not isinstance(int_range, dict) or not isinstance(int_range.get(_RANGE), dict):
        return False
    if int_range[_RANGE].get("step") != 1 or len(body.get("input", [])) != 2:
        return False
    start, end = body["input"]
    if start == {"Literal": {"Dyn": {"Int": 0}}}:
        return end == "Len"
    plus = {"BinaryExpr": {"left": "Len", "op": "Plus", "right": start}}
    return isinstance(start, dict) and "Literal" in start and end == plus


def _aligned(expression: pl_.Expr) -> _Alignment:
    meta = expression.meta
    if meta.is_column_selection(allow_aliasing=True):
        return _Alignment.ROWS
    if meta.is_literal():
        return _Alignment.VALUE if meta.is_scalar() else _Alignment.NONE
    if meta.is_scalar():
        return _Alignment.VALUE
    # The metadata describes the outermost operation only: abs() is elementwise
    # over a sorted column too, so every input must be aligned as well.
    if not _keeps_positions(expression):
        return _Alignment.NONE
    kinds = [_aligned(child) for child in meta.pop()]
    if _Alignment.ROWS in kinds and _Alignment.NONE not in kinds:
        return _Alignment.ROWS
    return _Alignment.NONE


def _keeps_positions(expression: pl_.Expr) -> bool:
    meta = expression.meta
    if meta.is_row_separable() and meta.is_length_preserving():
        return True
    return _operation(expression) in _POSITIONAL | _RENAMES | {_WINDOW}


def _operation(expression: pl_.Expr) -> str | None:
    """The outermost polars operation of an expression, as polars serializes
    it, followed by its variant for the operations named by one; None for a
    window that does not give each row a result."""
    node = json.loads(expression.meta.serialize(format="json"))
    if isinstance(node, str):
        return node
    name, body = next(iter(node.items()))
    if name == "Function":
        function = body["function"]
        if isinstance(function, str):
            return function
        operation, variant = next(iter(function.items()))
        if operation in _NAMED_BY_VARIANT and isinstance(variant, str):
            return f"{operation}.{variant}"
        return operation
    if name == _WINDOW and body.get("mapping") not in _WINDOWS_TO_ROWS:
        return None
    return name


def _flatten(values) -> list:
    flat: list = []
    for value in values:
        if isinstance(value, (list, tuple)):
            flat += list(value)
        else:
            flat.append(value)
    return flat


def _named(name: str, value) -> pl_.Expr:
    import polars as pl

    if isinstance(value, str):
        return pl.col(value).alias(name)
    if isinstance(value, pl.Expr):
        return value.alias(name)
    return pl.lit(value).alias(name)
