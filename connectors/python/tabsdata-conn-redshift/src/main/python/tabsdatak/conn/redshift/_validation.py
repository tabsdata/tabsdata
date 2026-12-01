#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

# noinspection PyProtectedMember
import tabsdatak._api as _api

# noinspection PyProtectedMember
from tabsdatak.conn.common._validation import (
    FqnDef,
    distinct_names_validate,
    marked_parts,
    name_validate,
)
from tabsdatak.conn.redshift.error import RedshiftErrorCode

# --- Identifier -----------------------------------------------------

IDENTIFIER_PATTERN = r'^(?:[A-Za-z_][A-Za-z0-9_$]*|"[^"\x00]+(?:""[^"\x00]+)*")$'

IDENTIFIER_VALIDATION = _api.ValueConstraints(
    _api.Rule.matches(IDENTIFIER_PATTERN, RedshiftErrorCode.REDSHIFT_9)
)

# A column is a single identifier: the same shape without the FQN separator,
# so a dotted value is rejected rather than read as a qualified reference.
COLUMN_VALIDATION = IDENTIFIER_VALIDATION

COPY_ROLE_PATTERN = (
    r"^(?:default|arn:aws[a-z-]*:iam::\d{12}:role/[A-Za-z0-9+=,.@_/-]+)$"
)

COPY_ROLE_VALIDATION = _api.ValueConstraints(
    _api.Rule.matches(COPY_ROLE_PATTERN, RedshiftErrorCode.REDSHIFT_10)
)

# --- Table FQN ------------------------------------------------------

# A table is ``table`` or ``schema.table``: a write goes to the database the
# connection is made to. Double quotes wrap a part with special characters,
# and a literal double quote inside one is doubled.
REDSHIFT_FQN_DEF = FqnDef(separator=".", quote='"', escape='"')

REDSHIFT_TABLE_FQN_VALIDATION = name_validate(
    REDSHIFT_FQN_DEF, max_parts=2, syntax="Redshift"
)


def fold(name: str, case_sensitive: bool = False) -> str:
    """The form two names are the same in. Redshift stores every identifier
    lower-cased, a quoted one too, unless the session has
    ``enable_case_sensitive_identifier`` on, where a name is what it is
    written as."""
    return name if case_sensitive else name.lower()


def stored_part(part: str, quoted: bool, case_sensitive: bool = False) -> str:
    """One part of a name written as an identifier, as Redshift stores it:
    lower-cased, unless it was quoted in a session that keeps case."""
    return part if quoted and case_sensitive else part.lower()


def column_key(name: str, case_sensitive: bool = False) -> str:
    """The stored form of a name written as a single identifier."""
    ((part, quoted),) = marked_parts(name, REDSHIFT_FQN_DEF)
    return stored_part(part, quoted, case_sensitive)


def table_key(name: str, case_sensitive: bool = False) -> tuple[str, ...]:
    """The stored form of each part of a table name."""
    return tuple(
        stored_part(part, quoted, case_sensitive)
        for part, quoted in marked_parts(name, REDSHIFT_FQN_DEF)
    )


# Lenient: an unquoted part is lower-cased whatever the session, and a quoted
# one is taken as written, which is right only for a session that keeps case.
# ``RedshiftDest.validate`` holds the names to the session's own rule.
REDSHIFT_DISTINCT_TABLES_VALIDATION = distinct_names_validate(
    REDSHIFT_FQN_DEF, str.lower
)


def quote_identifier(name: str) -> str:
    """``name`` as a double-quoted Redshift identifier."""
    return '"' + name.replace('"', '""') + '"'


def string_literal(value: str) -> str:
    """``value`` as a Redshift string literal. A backslash escapes inside
    one, so it is doubled along with the quote."""
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"
