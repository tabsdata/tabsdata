#
# Copyright 2026 Tabsdata Inc.
#

"""Selects that move their rows, run as that move on the whole frame.

The row operation of each expression, what it moves, its predicate or keys
and its options are read from the JSON form polars serializes expressions in,
and the rest of the expression is rebuilt from that form with
``Expr.deserialize``: selection.py describes that dependency on polars, its
limits and the alternative to it. Every expression goes through the read
back here, so one nested deeper than polars reads back is not moved, and its
system columns are restated.

After a polars upgrade, the tests of test_select_rows.py under "what the move
takes from polars" say what changed: the name and the fields of each row
operation, every option the move reads from it, the leaves that read the
frame, and the depth an expression is read back at. A field or an option
polars adds to a row operation fails them until the move either honours it
or refuses the operation.
"""

from __future__ import annotations

import io
import json
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import polars as pl_

_FILTER = "Filter"
_SLICE = "Slice"
_SORT = "Sort"
_SORT_BY = "SortBy"
_REVERSE = "Reverse"
_DROP_NULLS = "DropNulls"
_DIFF = "Diff"
_DIFF_DROPPING_ROWS = {_DIFF: "Drop"}
_NULL = {"Literal": {"Scalar": {"Null": "Null"}}}
_WINDOW = "Over"


class _Refused(Exception):
    pass


@dataclass
class _Move:
    """A row operation inside an expression: what it does to the rows, and what
    two of them must share to do the same to them."""

    kind: str
    key: str
    source: dict
    keys: list = field(default_factory=list)
    options: dict = field(default_factory=dict)


def move_rows_first(
    lazyframe: pl_.LazyFrame, expressions: list, selected: pl_.Schema
) -> tuple[pl_.LazyFrame, list[pl_.Expr]] | None:
    """A select whose expressions all move or drop the rows the same way, as
    that row operation on the whole frame followed by a select of the rest, so
    every column, the system ones included, moves with its row. Returns the
    moved frame and the expressions to select from it, named as ``selected``
    names the select's outputs; None for any other select, or one the check
    cannot read.

    Each expression must be either a single value, evaluated on the frame
    before the move as the select evaluates it, or the same row operation
    (filter, slice, head, tail, sort, sort_by, reverse, drop_nulls, or a diff
    that drops the rows it has no difference for) under operations that keep
    each row in place, beside nothing but constants and single values. A column
    beside a sort, or two sorts by different keys, pair rows of two orders, and
    no order of the frame gives that."""
    try:
        return _moved(lazyframe, expressions, selected)
    except Exception:
        return None


def _moved(
    lazyframe: pl_.LazyFrame, expressions: list, selected: pl_.Schema
) -> tuple[pl_.LazyFrame, list[pl_.Expr]] | None:
    import polars as pl

    from tabsdatak.tableframe._engine.column.selection import _Alignment, _alignment

    names = selected.names()
    if len(names) != len(expressions):
        return None
    staged: dict[str, pl_.Expr] = {}
    outputs: list[pl_.Expr] = []
    moves: list[_Move] = []
    for expression, name in zip(expressions, names):
        if not isinstance(expression, pl.Expr):
            return None
        kind = _alignment(expression)
        node = _tree(expression, read_back=kind is _Alignment.NONE)
        if kind is _Alignment.VALUE:
            outputs.append(_value(node, expression, staged).alias(name))
            continue
        if kind is not _Alignment.NONE:
            return None
        found = [part for part in _walk(node) if _move_of(part) is not None]
        if len(found) != 1:
            return None
        move = _move_of(found[0])
        moved = _stage(_source(move), staged)
        rest = _staged_beside(_replaced(node, found[0], _column(moved)), moved, staged)
        if any(list(part) == [_WINDOW] for part in _walk(rest)):
            return None
        remainder = _expression(rest)
        if _alignment(remainder) is not _Alignment.ROWS:
            return None
        move.options["moved"] = moved
        moves.append(move)
        outputs.append(remainder.alias(name))
    if not moves or any(
        (move.kind, move.key) != (moves[0].kind, moves[0].key) for move in moves
    ):
        return None
    rows = _row_operation(moves[0], staged)
    frame = rows(
        lazyframe.with_columns(*(value.alias(name) for name, value in staged.items()))
    )
    if frame.select(*outputs).collect_schema() != selected:
        return None
    return frame, outputs


def _tree(expression: pl_.Expr, read_back: bool = False):
    """A serialized expression as a tree, with a warning in the log for one
    that is to be read back and polars is close to not reading back. The row
    check has already warned of one that needs placeholders."""
    from tabsdatak.tableframe._engine.column.selection import (
        needs_placeholders,
        parsed,
    )

    text = expression.meta.serialize(format="json")
    return parsed(text, read_back and not needs_placeholders(text))


def _expression(node) -> pl_.Expr:
    import polars as pl

    return pl.Expr.deserialize(io.StringIO(json.dumps(node)), format="json")


def _column(name: str) -> dict:
    return {"Column": name}


def _walk(node):
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from _walk(value)


def _replaced(node, target, replacement):
    if node is target:
        return replacement
    if isinstance(node, dict):
        return {
            key: _replaced(value, target, replacement) for key, value in node.items()
        }
    if isinstance(node, list):
        return [_replaced(value, target, replacement) for value in node]
    return node


def _reads(node) -> bool:
    """Whether a serialized expression reads the frame, so its value depends on
    the rows it runs on; a constant does not."""
    if node == "Len":
        return True
    if isinstance(node, dict):
        if {"Column", "Selector"} & set(node):
            return True
        return any(_reads(value) for value in node.values())
    if isinstance(node, list):
        return any(_reads(value) for value in node)
    return False


def _stage(expression: pl_.Expr, staged: dict) -> str:
    """Evaluate ``expression`` on the frame before the move, under a column name
    of its own."""
    from tabsdatak.tableframe._engine.column.generator import temp_column

    name = temp_column()
    staged[name] = expression
    return name


def _value(node, expression: pl_.Expr, staged: dict) -> pl_.Expr:
    """A single value: staged when it reads the frame, since the move changes
    what an aggregate or len() sees; a constant is the same on any rows."""
    import polars as pl

    if not _reads(node):
        return expression
    return pl.col(_stage(expression, staged))


def _staged_beside(node, moved: str, staged: dict):
    """The operations above a move, with each part beside it that reads the
    frame staged before the move. Such a part must be a single value: one that
    spans the rows would pair them across two orders."""
    from tabsdatak.tableframe._engine.column.selection import _Alignment, _alignment

    if node == _column(moved):
        return node
    if not any(part == _column(moved) for part in _walk(node)):
        if not _reads(node):
            return node
        try:
            expression = _expression(node)
        except Exception:
            # An option of the operation above, not an expression of its own.
            return node
        if _alignment(expression) is not _Alignment.VALUE:
            raise _Refused
        return _column(_stage(expression, staged))
    if isinstance(node, dict):
        return {
            key: _staged_beside(value, moved, staged) for key, value in node.items()
        }
    if isinstance(node, list):
        return [_staged_beside(value, moved, staged) for value in node]
    return node


def _source(move: _Move) -> pl_.Expr:
    """What the move moves, evaluated on the frame before it: for a diff that
    drops rows, the diff that keeps them, whose rows the move then drops."""
    from tabsdatak.tableframe._engine.column.selection import _Alignment, _alignment

    source = _expression(move.source)
    if _alignment(source) is not _Alignment.ROWS:
        raise _Refused
    if move.kind == _DIFF:
        return source.diff(move.options["periods"])
    return source


def _literal_int(node) -> int:
    value = None
    if isinstance(node, dict):
        value = node.get("Literal", {}).get("Dyn", {}).get("Int")
    if isinstance(value, bool) or not isinstance(value, int):
        raise _Refused
    return value


def _move_of(node) -> _Move | None:
    """The row operation a serialized expression is, by the name polars
    serializes it with; None for any other operation."""
    if not isinstance(node, dict) or len(node) != 1:
        return None
    name, body = next(iter(node.items()))
    if name == _FILTER:
        key = json.dumps(body["by"], sort_keys=True)
        return _Move(_FILTER, key, body["input"], [body["by"]])
    if name == _SLICE:
        offset = _literal_int(body["offset"])
        length = None if body["length"] == _NULL else _literal_int(body["length"])
        options = {"offset": offset, "length": length}
        return _Move(_SLICE, json.dumps([offset, length]), body["input"], [], options)
    if name == _SORT:
        options = dict(body["options"])
        key = json.dumps([body["expr"], options], sort_keys=True)
        return _Move(_SORT, key, body["expr"], [], options)
    if name == _SORT_BY:
        options = dict(body["sort_options"])
        key = json.dumps([body["by"], options], sort_keys=True)
        return _Move(_SORT_BY, key, body["expr"], list(body["by"]), options)
    if name != "Function" or not isinstance(body, dict):
        return None
    function = body.get("function")
    inputs = body.get("input", [])
    if function == _REVERSE:
        return _Move(_REVERSE, "", inputs[0])
    if function == _DROP_NULLS:
        return _Move(_DROP_NULLS, json.dumps(inputs[0], sort_keys=True), inputs[0])
    if function == _DIFF_DROPPING_ROWS:
        periods = _literal_int(inputs[1])
        return _Move(_DIFF, json.dumps(periods), inputs[0], [], {"periods": periods})
    return None


def _row_operation(move: _Move, staged: dict):
    """The move as an operation on the whole frame, its keys and predicate
    evaluated on the frame before it, as the select evaluates them."""
    import polars as pl

    from tabsdatak.tableframe._engine.column.selection import _Alignment, _alignment

    keys = []
    for key in move.keys:
        expression = _expression(key)
        if _alignment(expression) not in (_Alignment.ROWS, _Alignment.VALUE):
            raise _Refused
        keys.append(pl.col(_stage(expression, staged)))
    moved = pl.col(move.options["moved"])
    if move.kind == _FILTER:
        return lambda frame: frame.filter(keys[0])
    if move.kind == _SLICE:
        offset, length = move.options["offset"], move.options["length"]
        return lambda frame: frame.slice(offset, length)
    if move.kind in (_SORT, _SORT_BY):
        if move.options.get("limit") is not None:
            raise _Refused
        by = keys or [moved]
        return lambda frame: frame.sort(
            by,
            descending=move.options["descending"],
            nulls_last=move.options["nulls_last"],
            maintain_order=move.options["maintain_order"],
        )
    if move.kind == _REVERSE:
        return lambda frame: frame.reverse()
    if move.kind == _DROP_NULLS:
        return lambda frame: frame.filter(moved.is_not_null())
    periods = move.options["periods"]
    position = pl.int_range(pl.len())
    if periods >= 0:
        return lambda frame: frame.filter(position >= periods)
    return lambda frame: frame.filter(position < pl.len() + periods)
