#
# Copyright 2026 Tabsdata Inc.
#

"""Evolving a Redshift target with ``ALTER`` statements.

Redshift evolves nothing while it loads, so a target is diffed against the
incoming batch with the shared Iceberg machinery
(``tabsdatak.conn.common.sql._schema``) and brought to it here: a column
the batch has and the table lacks is added, and a ``VARCHAR`` the batch has
outgrown is lengthened. Redshift alters no other type, so any other change
of type is refused unless every value of the batch fits the column as it
is.

Redshift lengthens a ``VARCHAR`` only outside a transaction, so a write
does it ahead of its own, with :func:`lengthen`, and the diff it runs
inside the transaction finds the column already long enough.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._schema.delta import (
    Action,
    DialectRenderer,
    SchemaChange,
    TypeWideningMap,
)

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._schema.evolution import (
    SchemaEvolutionTarget,
    evolve_with_iceberg,
)

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._schema.footer import column_range

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._schema.policy import SchemaEvolution

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _types

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._validation import quote_identifier

if TYPE_CHECKING:
    import polars as pl
    import pyarrow.parquet as pq


class RedshiftRenderer(DialectRenderer):
    SUPPORTED_ACTIONS = {Action.ADD_COLUMN, Action.ALTER_TYPE}
    SUPPORTS_REORDER = False

    def column_def(
        self,
        name: str,
        type_: str,
        nullable: bool,
        default: str | None,
    ) -> str:
        return f"{quote_identifier(name)} {type_}"

    def render_alter(
        self,
        table_name: str,
        change: SchemaChange,
    ) -> str | None:
        column = quote_identifier(change.column)
        if change.action is Action.ADD_COLUMN:
            # No NOT NULL and no DEFAULT: the rows already in the table have
            # no value for a column being added to it.
            return (
                f"ALTER TABLE {table_name} ADD COLUMN {column} {change.detail['type']}"
            )
        if change.action is Action.ALTER_TYPE:
            return lengthening(table_name, change.column, change.detail["new_type"])
        return None


def lengthening(table_name: str, column: str, type_: str) -> str:
    """The statement giving ``column`` a longer type. Redshift runs it only
    outside a transaction."""
    return (
        f"ALTER TABLE {table_name} ALTER COLUMN {quote_identifier(column)} TYPE {type_}"
    )


# Redshift alters only the length of a VARCHAR, which a map keyed by type
# name cannot say; :func:`_types.can_widen` reads the lengths and answers.
REDSHIFT_TYPE_WIDENING_MAP: TypeWideningMap = {}


@dataclass(frozen=True)
class Batch:
    """What is known of a staged batch's values without reading them back.

    Args:
        rows: How many rows it holds.
        footers: The footers of its parquet files.
        lengths: The longest value of each text or bytes column, in bytes.
    """

    rows: int = 0
    footers: list[pq.FileMetaData] = field(default_factory=list)
    lengths: dict[str, int] = field(default_factory=dict)

    def fits(self, column: str, stored: str, batch: str) -> bool:
        """Whether every value of ``column``, of the type ``batch``, fits a
        table column of the type ``stored``."""
        if _types.holds(stored, batch) or self.rows == 0:
            return True
        length = _types.length_of(stored, batch)
        if length is not None:
            return self.lengths.get(column, length + 1) <= length
        holds = _types.holder(stored, batch)
        if holds is None:
            return False
        values = column_range(self.footers, column)
        if values is None:
            return False
        low, high = values
        return low is None or (holds(low) and holds(high))


def evolve(
    engine: SchemaEvolutionTarget,
    target: str,
    columns: list[tuple[str, str]],
    batch: Batch,
    evolution: SchemaEvolution,
    marker: str | None = None,
) -> list[str]:
    """``ALTER`` ``target`` to meet ``columns``, the batch's, as far as
    ``evolution`` allows, returning the columns changed.

    A column whose type differs from the batch's is read as unchanged when
    every value of the batch fits it. Left alone, the diff would report a
    retype Redshift cannot make and the policy would refuse the write over a
    column whose values the load takes as they are.
    """
    stored = {engine.fold(name): type_ for name, type_ in engine.target_columns(target)}
    aligned = [
        (
            name,
            (
                stored[engine.fold(name)]
                if engine.fold(name) in stored
                and batch.fits(name, stored[engine.fold(name)], type_)
                else type_
            ),
        )
        for name, type_ in columns
    ]
    return evolve_with_iceberg(
        engine,
        target,
        aligned,
        marker=marker,
        renderer=RedshiftRenderer(),
        widening_map=REDSHIFT_TYPE_WIDENING_MAP,
        can_safely_widen=_types.can_widen,
        same_base=_types.same_base,
        evolution=evolution,
    )


def lengthen(
    engine: SchemaEvolutionTarget,
    target: str,
    frame: pl.LazyFrame,
    marker: str | None = None,
) -> list[str]:
    """Lengthen every ``VARCHAR`` of ``target`` that a text column of
    ``frame`` has outgrown, to the longest Redshift has, returning the columns
    lengthened. For ``schema_evolution="update"``, outside a transaction.

    The frame is read, for the longest value of each such column, only when
    the table has a ``VARCHAR`` shorter than that: a table the connector
    created has none.
    """
    import polars as pl

    stored = {
        engine.fold(name): (name, type_)
        for name, type_ in engine.target_columns(target)
    }
    folded_marker = engine.fold(marker) if marker is not None else None
    short = {
        name: stored[engine.fold(name)]
        for name, dtype in frame.collect_schema().items()
        if dtype == pl.String
        and engine.fold(name) != folded_marker
        and engine.fold(name) in stored
        and _types.can_widen(stored[engine.fold(name)][1], _types.TEXT)
    }
    if not short:
        return []
    longest = (
        frame
        .select([pl.col(name).str.len_bytes().max() for name in short])
        .collect()
        .row(0)
    )
    lengthened = []
    for (column, type_), length in zip(short.values(), longest, strict=True):
        if length is not None and not _types.holds(type_, f"VARCHAR({length})"):
            engine.execute(lengthening(target, column, _types.TEXT))
            lengthened.append(column)
    return lengthened
