#
# Copyright 2026 Tabsdata Inc.
#

"""The statements a write runs against Redshift, over one session."""

from __future__ import annotations

import logging
import uuid

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _iceberg, _types

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._session import RedshiftSession

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._validation import (
    fold,
    quote_identifier,
    string_literal,
    table_key,
)

logger = logging.getLogger(__name__)

STAGE_PREFIX = "td_stage_"
DEFAULT_ROLE = "default"


def copy_authorization(role: str) -> str:
    """The clause naming the IAM role a ``COPY`` reads the staged files with."""
    if role == DEFAULT_ROLE:
        return "IAM_ROLE default"
    return f"IAM_ROLE {string_literal(role)}"


class RedshiftWarehouse:
    """The tables of one database, addressed by the names a destination
    writes: ``table`` or ``schema.table``, an unqualified one in ``schema``.

    Satisfies
    :class:`~tabsdatak.conn.common.sql._schema.evolution.SchemaEvolutionTarget`,
    so a bulk load evolves its target through it.
    """

    def __init__(
        self,
        session: RedshiftSession,
        schema: str,
        copy_role: str,
        case_sensitive: bool = False,
    ) -> None:
        self._session = session
        self._schema = schema
        self._copy_role = copy_role
        self._case_sensitive = case_sensitive

    @property
    def session(self) -> RedshiftSession:
        return self._session

    # --- Names ---------------------------------------------------------

    def parts(self, table: str) -> tuple[str, str]:
        """``(schema, table)`` as Redshift stores them: lower-cased, but for
        a quoted part in a session that keeps case."""
        key = table_key(table, self._case_sensitive)
        return (key[0], key[1]) if len(key) == 2 else (self._schema, key[0])

    def fqn(self, table: str) -> str:
        """``table`` fully qualified and quoted, for a statement."""
        schema, name = self.parts(table)
        return f"{quote_identifier(schema)}.{quote_identifier(name)}"

    def fold(self, name: str) -> str:
        return fold(name, self._case_sensitive)

    # --- Catalog -------------------------------------------------------

    def table_exists(self, table: str) -> bool:
        schema, name = self.parts(table)
        return bool(
            self._session.query(
                "SELECT 1 FROM information_schema.tables"
                " WHERE table_schema = %s AND table_name = %s",
                (schema, name),
            )
        )

    def target_columns(self, target: str) -> list[tuple[str, str]]:
        """``(name, type)`` per column ``target`` has, in its own order."""
        schema, name = self.parts(target)
        rows = self._session.query(
            "SELECT column_name, data_type, character_maximum_length,"
            " numeric_precision, numeric_scale FROM information_schema.columns"
            " WHERE table_schema = %s AND table_name = %s"
            " ORDER BY ordinal_position",
            (schema, name),
        )
        return [
            (row[0], _types.stored_type(row[1], row[2], row[3], row[4])) for row in rows
        ]

    # --- Definition ----------------------------------------------------

    def execute(self, statement: str) -> None:
        logger.debug("redshift: %s", statement)
        self._session.execute(statement)

    def create_table(self, table: str, columns: list[tuple[str, str]]) -> None:
        self.execute(
            f"CREATE TABLE IF NOT EXISTS {self.fqn(table)} ({_definitions(columns)})"
        )

    def create_stage(self, columns: list[tuple[str, str]]) -> str:
        """Create a temporary table with ``columns``, the layout of a batch's
        files, and return its name, quoted. A ``COPY`` of parquet matches
        columns by position, so only a table made for the files is safe to
        load them into. It goes with the session."""
        stage = quote_identifier(f"{STAGE_PREFIX}{uuid.uuid4().hex}")
        self.execute(f"CREATE TEMPORARY TABLE {stage} ({_definitions(columns)})")
        return stage

    def drop(self, relation: str) -> None:
        self.execute(f"DROP TABLE IF EXISTS {relation}")

    def evolve(
        self,
        table: str,
        columns: list[tuple[str, str]],
        batch: _iceberg.Batch,
        evolution: str,
    ) -> list[str]:
        return _iceberg.evolve(self, self.fqn(table), columns, batch, evolution)

    def lengthen(self, table: str, frame, marker: str | None = None) -> list[str]:
        return _iceberg.lengthen(self, self.fqn(table), frame, marker)

    # --- Watermark -----------------------------------------------------

    def is_stamped(self, table: str, column: str, transaction_id: str) -> bool:
        """Whether ``table`` holds a row stamped with ``transaction_id`` in
        ``column``. A table that does not exist, or has no such column, has
        none, and is not probed for one."""
        existing = {self.fold(name) for name, _ in self.target_columns(table)}
        if self.fold(column) not in existing:
            return False
        return bool(
            self._session.query(
                f"SELECT 1 FROM {self.fqn(table)}"
                f" WHERE {quote_identifier(column)} = %s LIMIT 1",
                (transaction_id,),
            )
        )

    def ensure_watermark_column(self, table: str, column: str) -> bool:
        """Add the watermark column to ``table`` unless it is there, saying
        whether it was added. The rows already there keep a NULL in it."""
        existing = {self.fold(name) for name, _ in self.target_columns(table)}
        if self.fold(column) in existing:
            return False
        self.execute(
            f"ALTER TABLE {self.fqn(table)} ADD COLUMN"
            f" {quote_identifier(column)} {_types.WATERMARK_TYPE}"
        )
        return True

    # --- Data ----------------------------------------------------------

    def copy(self, relation: str, manifest: str, nested: bool) -> None:
        """Load the files ``manifest`` lists into ``relation``, whose columns
        are the files', in their order."""
        # SERIALIZETOJSON qualifies the format, so it comes before MANIFEST: it
        # loads a nested parquet column into a SUPER one.
        options = (
            "FORMAT AS PARQUET SERIALIZETOJSON MANIFEST"
            if nested
            else "FORMAT AS PARQUET MANIFEST"
        )
        self.execute(
            f"COPY {relation} FROM {string_literal(manifest)}"
            f" {copy_authorization(self._copy_role)} {options}"
        )

    def empty(self, table: str) -> None:
        """Delete every row of ``table``. A ``TRUNCATE`` commits the
        transaction it runs in, so only a session that holds none uses it."""
        if self._session.transactional:
            self.execute(f"DELETE FROM {self.fqn(table)}")
        else:
            self.execute(f"TRUNCATE {self.fqn(table)}")

    def insert(self, table: str, names: list[str], relation: str) -> None:
        columns = ", ".join(quote_identifier(name) for name in names)
        self.execute(
            f"INSERT INTO {self.fqn(table)} ({columns})"
            f" SELECT {columns} FROM {relation}"
        )

    def load(
        self,
        table: str,
        columns: list[tuple[str, str]],
        manifest: str,
        nested: bool,
    ) -> None:
        """Load the files ``manifest`` lists, whose layout is ``columns``,
        into ``table``, matching the columns by name: straight into it when
        its layout is the files', through a temporary table otherwise."""
        if self._layout(self.target_columns(table)) == self._layout(columns):
            self.copy(self.fqn(table), manifest, nested)
            return
        stage = self.create_stage(columns)
        self.copy(stage, manifest, nested)
        self.insert(table, [name for name, _ in columns], stage)
        self.drop(stage)

    def _layout(self, columns: list[tuple[str, str]]) -> list[tuple[str, str]]:
        return [(self.fold(name), type_) for name, type_ in columns]


def _definitions(columns: list[tuple[str, str]]) -> str:
    return ", ".join(f"{quote_identifier(name)} {type_}" for name, type_ in columns)
