#
# Copyright 2026 Tabsdata Inc.
#

"""Rendering the statements every SQL destination runs to apply a batch."""

from __future__ import annotations

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._merge import MergeCfg

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._merge.dialect import MergeDialect, Staged
from tabsdatak.conn.common.sql.cdc.constants import OP_DELETE, OP_INSERT, OP_UPDATE

# The markers ``MergeCfg.op_column`` carries, and what each one makes the merge
# do with the row -- ``CdcOperation``'s, so a CDC source in this family feeds a
# merge without a translation step. Lower case, and the column is lower-cased
# before it is compared, so a feed emitting either case works.
#
# ``.value``, not the member: these are interpolated into the marker predicates,
# and formatting a str-mixin enum yields ``"CdcOperation.INSERT"`` -- which would
# be valid SQL that no row can ever match.
_INSERT = OP_INSERT.value
_UPDATE = OP_UPDATE.value
_DELETE = OP_DELETE.value


def render_merge(
    dialect: MergeDialect,
    target: str,
    staged: Staged,
    cfg: MergeCfg,
    columns: list[str],
) -> str:
    """The statement applying ``staged`` onto ``target``.

    ``columns`` are what gets written: the columns both sides have, without the
    marker. Naming them explicitly is what keeps the marker out of the target --
    the clauses read it off the source and no write list mentions it -- and it
    lifts the demand that both sides carry the same columns, so a batch wider or
    narrower than the target is not the statement's problem. A dialect whose
    grammar can say the same thing with a wildcard sets
    :attr:`MergeSyntax.wildcard_writes` and gets that instead.

    ``MergeCfg.op_column`` gates all three clauses on the marker each incoming
    row carries, lower-cased so a feed emitting either case is claimed. The
    DELETE clause precedes the UPDATE clause because these engines take the
    first matching ``WHEN MATCHED``: a row marked for deletion is deleted rather
    than falling through to the update.
    """
    syntax = dialect.syntax
    quote = dialect.quote_column
    into, using = syntax.target_alias, syntax.source_alias
    keys = cfg._keys()

    on = " AND ".join(f"{into}.{quote(key)} = {using}.{quote(key)}" for key in keys)
    marker = quote(cfg._op_column())

    def marked(op: str) -> str:
        return f" AND (LOWER({using}.{marker}) = '{op}')"

    clauses = [
        f"MERGE{syntax.evolution_modifier} INTO {target} AS {into}"
        f" USING {staged.relation} AS {using} ON {on}",
        f"WHEN MATCHED{marked(_DELETE)} THEN DELETE",
    ]

    if syntax.wildcard_writes is not None:
        written = syntax.wildcard_writes.format(marker=marker)
        clauses.append(f"WHEN MATCHED{marked(_UPDATE)} THEN UPDATE SET {written}")
        clauses.append(f"{syntax.not_matched}{marked(_INSERT)} THEN INSERT {written}")
        return " ".join(clauses)

    # Keys are what the row matched on, so an update never reassigns them.
    # Compared folded, because the write list carries the batch's spelling and
    # the keys their folded one. A batch carrying nothing but keys has nothing to
    # update and the clause is left off rather than emitted empty.
    folded_keys = {dialect.fold(key) for key in keys}
    updatable = [name for name in columns if dialect.fold(name) not in folded_keys]
    if updatable:
        assignments = ", ".join(
            f"{_assigned(syntax, quote, into, name)} = {using}.{quote(name)}"
            for name in updatable
        )
        clauses.append(f"WHEN MATCHED{marked(_UPDATE)} THEN UPDATE SET {assignments}")

    # One list, used twice, so the column and value orders cannot drift apart.
    inserted = ", ".join(quote(name) for name in columns)
    values = ", ".join(f"{using}.{quote(name)}" for name in columns)
    clauses.append(
        f"{syntax.not_matched}{marked(_INSERT)} THEN"
        f" INSERT ({inserted}) VALUES ({values})"
    )
    return " ".join(clauses)


def render_replace(
    dialect: MergeDialect,
    target: str,
    staged: Staged,
    cfg: MergeCfg,
    columns: list[str],
) -> str:
    """The statement replacing ``target``'s rows with ``staged``'s.

    For a batch that loads or truncates the table: coalesced, it holds the
    whole table as of its last reset, every row an insert, so the target keeps
    none of its own rows -- a key the batch shares with it takes the batch's
    values, and a key the batch lacks is gone. One statement, so no reader sees
    the table between being emptied and being refilled, and a failure leaves it
    as it was.

    ``columns`` are what gets written, as for :func:`render_merge`, and a target
    column outside them takes a NULL. The marker gates nothing here: every
    staged row is an insert.
    """
    syntax = dialect.syntax
    quote = dialect.quote_column
    inserted = ", ".join(quote(name) for name in columns)

    if syntax.replace == "overwrite":
        return (
            f"INSERT OVERWRITE INTO {target} ({inserted})"
            f" SELECT {inserted} FROM {staged.relation}"
        )

    into, using = syntax.target_alias, syntax.source_alias
    if syntax.wildcard_writes is not None:
        marker = quote(cfg._op_column())
        insert = f"INSERT {syntax.wildcard_writes.format(marker=marker)}"
    else:
        values = ", ".join(f"{using}.{quote(name)}" for name in columns)
        insert = f"INSERT ({inserted}) VALUES ({values})"
    # ON FALSE matches nothing: every staged row is inserted and every target
    # row deleted. The insert clause comes first because some grammars take the
    # NOT MATCHED BY SOURCE clauses last.
    return " ".join([
        f"MERGE{syntax.evolution_modifier} INTO {target} AS {into}"
        f" USING {staged.relation} AS {using} ON FALSE",
        f"{syntax.not_matched} THEN {insert}",
        "WHEN NOT MATCHED BY SOURCE THEN DELETE",
    ])


def merge_statements(
    dialect: MergeDialect,
    target: str,
    staged: Staged,
    cfg: MergeCfg,
    columns: list[str],
) -> list[str]:
    """The statements applying ``staged`` onto ``target``, in the order they
    run: :func:`render_merge` alone, or what a grammar without clause
    predicates needs instead -- see :attr:`MergeSyntax.clause_predicates`."""
    if dialect.syntax.clause_predicates:
        return [render_merge(dialect, target, staged, cfg, columns)]
    return _render_unconditional(dialect, target, staged, cfg, columns)


def replace_statements(
    dialect: MergeDialect,
    target: str,
    staged: Staged,
    cfg: MergeCfg,
    columns: list[str],
) -> list[str]:
    """The statements replacing ``target``'s rows with ``staged``'s, in the
    order they run: :func:`render_replace` alone, or an emptying statement and
    an ``INSERT ... SELECT`` -- see :attr:`MergeSyntax.replace`."""
    syntax = dialect.syntax
    if syntax.replace not in ("delete", "truncate"):
        return [render_replace(dialect, target, staged, cfg, columns)]
    inserted = ", ".join(dialect.quote_column(name) for name in columns)
    emptying = (
        f"DELETE FROM {target}" if syntax.replace == "delete" else f"TRUNCATE {target}"
    )
    return [
        emptying,
        f"INSERT INTO {target} ({inserted}) SELECT {inserted} FROM {staged.relation}",
    ]


def _render_unconditional(
    dialect: MergeDialect,
    target: str,
    staged: Staged,
    cfg: MergeCfg,
    columns: list[str],
) -> list[str]:
    """A ``DELETE`` of the rows marked for deletion, then the write of the
    rows marked as inserts and updates.

    The batch holds one row per key, so no key is in two statements and their
    order decides nothing. A row with any other marker is in none of them.

    The write is a ``MERGE`` that reads the marker inside its source subquery,
    the only place this grammar lets a predicate go, and so cannot hold an
    insert back from a key it matches or an update from one it does not:
    either one is written. Under :attr:`MergeSyntax.marker_exact` it is an
    ``UPDATE`` of the rows marked as updates and an ``INSERT`` of the rows
    marked as inserts whose key the target lacks.

    A batch carrying nothing but keys has nothing to update, and this grammar
    has no ``MERGE`` with one clause, so its rows are inserted where their key
    is absent.
    """
    syntax = dialect.syntax
    quote = dialect.quote_column
    using = syntax.source_alias
    into = syntax.target_alias if syntax.target_aliased else None
    qualifier = into or dialect.target_qualifier(target)
    aliased = f"{target} AS {into}" if into else target
    keys = cfg._keys()
    marker = quote(cfg._op_column())

    def marked(*ops: str) -> str:
        column = f"LOWER({using}.{marker})"
        if len(ops) == 1:
            return f"{column} = '{ops[0]}'"
        return f"{column} IN ({', '.join(repr(op) for op in ops)})"

    on = " AND ".join(
        f"{qualifier}.{quote(key)} = {using}.{quote(key)}" for key in keys
    )
    statements = [
        f"DELETE FROM {aliased} WHERE EXISTS (SELECT 1 FROM {staged.relation}"
        f" AS {using} WHERE {on} AND {marked(_DELETE)})"
    ]

    inserted = ", ".join(quote(name) for name in columns)
    folded_keys = {dialect.fold(key) for key in keys}
    updatable = [name for name in columns if dialect.fold(name) not in folded_keys]
    assignments = ", ".join(
        f"{_assigned(syntax, quote, qualifier, name)} = {using}.{quote(name)}"
        for name in updatable
    )

    def insert_absent(*ops: str) -> str:
        return (
            f"INSERT INTO {target} ({inserted}) SELECT {inserted} FROM"
            f" {staged.relation} AS {using} WHERE {marked(*ops)} AND NOT EXISTS"
            f" (SELECT 1 FROM {aliased} WHERE {on})"
        )

    if syntax.marker_exact:
        if updatable:
            statements.append(
                f"UPDATE {aliased} SET {assignments} FROM {staged.relation}"
                f" AS {using} WHERE {on} AND {marked(_UPDATE)}"
            )
        statements.append(insert_absent(_INSERT))
        return statements

    if not updatable:
        statements.append(insert_absent(_INSERT, _UPDATE))
        return statements

    values = ", ".join(f"{using}.{quote(name)}" for name in columns)
    statements.append(
        f"MERGE{syntax.evolution_modifier} INTO {aliased} USING (SELECT {inserted}"
        f" FROM {staged.relation} AS {using} WHERE {marked(_INSERT, _UPDATE)})"
        f" AS {using} ON {on}"
        f" WHEN MATCHED THEN UPDATE SET {assignments}"
        f" {syntax.not_matched} THEN INSERT ({inserted}) VALUES ({values})"
    )
    return statements


def _assigned(syntax, quote, into: str, name: str) -> str:
    """The left-hand side of one update item."""
    return f"{into}.{quote(name)}" if syntax.update_qualified else quote(name)
