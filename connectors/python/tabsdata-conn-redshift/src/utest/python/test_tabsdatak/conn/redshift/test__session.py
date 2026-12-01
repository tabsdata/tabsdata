#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._session import RedshiftSession
from tabsdatak.conn.redshift.error import (
    RedshiftErrorCode,
    RedshiftRuntimeException,
)

pytestmark = pytest.mark.redshift


class _Cursor:
    def __init__(self, connection: "_Connection") -> None:
        self._connection = connection
        self.closed = False

    def execute(self, *args) -> None:
        self._connection.executed.append(args)

    def fetchall(self):
        return [[1, "a"]]

    def close(self) -> None:
        self.closed = True


class _Connection:
    def __init__(self, **parameters) -> None:
        self.parameters = parameters
        self.autocommit = False
        self.executed: list[tuple] = []
        self.committed = self.rolled_back = 0
        self.closed = False

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def commit(self) -> None:
        self.committed += 1

    def rollback(self) -> None:
        self.rolled_back += 1

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def connections(monkeypatch) -> list[_Connection]:
    made: list[_Connection] = []

    def connect(**parameters):
        made.append(_Connection(**parameters))
        return made[-1]

    monkeypatch.setitem(
        sys.modules, "redshift_connector", SimpleNamespace(connect=connect)
    )
    return made


def test_a_transactional_session_leaves_the_driver_to_open_the_transaction(
    connections,
):
    RedshiftSession({"host": "h", "timeout": 5}, transactional=True)
    (connection,) = connections
    assert connection.parameters == {"host": "h", "timeout": 5}
    assert connection.autocommit is False


def test_a_session_without_a_transaction_commits_each_statement(connections):
    session = RedshiftSession({"host": "h"}, transactional=False)
    session.commit()
    session.rollback()
    (connection,) = connections
    assert connection.autocommit is True
    assert (connection.committed, connection.rolled_back) == (0, 0)


def test_a_statement_is_sent_untouched_without_parameters(connections):
    session = RedshiftSession({"host": "h"}, transactional=True)
    session.execute("COPY t FROM 's3://b/100%.manifest'")
    session.execute("SELECT %s", ["x"])
    assert connections[0].executed == [
        ("COPY t FROM 's3://b/100%.manifest'",),
        ("SELECT %s", ("x",)),
    ]


def test_a_query_returns_its_rows(connections):
    session = RedshiftSession({"host": "h"}, transactional=True)
    assert session.query("SELECT 1, 'a'") == [(1, "a")]


def test_a_block_commits_its_statements_ahead_of_the_transaction(connections):
    session = RedshiftSession({"host": "h"}, transactional=True)
    (connection,) = connections
    with session.autocommitting():
        assert connection.autocommit is True
        session.execute("ALTER TABLE t ALTER COLUMN b TYPE VARCHAR(9)")
    assert connection.autocommit is False
    # Rolled back first: the driver refuses nothing, and a statement of an
    # open transaction would otherwise be committed with the block's.
    assert connection.rolled_back == 1


def test_a_failure_in_the_block_still_restores_the_transaction(connections):
    session = RedshiftSession({"host": "h"}, transactional=True)
    with pytest.raises(ValueError):
        with session.autocommitting():
            raise ValueError
    assert connections[0].autocommit is False


def test_without_a_transaction_the_block_changes_nothing(connections):
    session = RedshiftSession({"host": "h"}, transactional=False)
    with session.autocommitting():
        session.execute("ALTER TABLE t ALTER COLUMN b TYPE VARCHAR(9)")
    (connection,) = connections
    assert connection.autocommit is True and connection.rolled_back == 0


def test_closing_closes_the_connection(connections):
    RedshiftSession({"host": "h"}, transactional=True).close()
    assert connections[0].closed


def test_a_transaction_is_committed_or_rolled_back(connections):
    session = RedshiftSession({"host": "h"}, transactional=True)
    session.commit()
    session.rollback()
    assert (connections[0].committed, connections[0].rolled_back) == (1, 1)


def test_a_failure_to_connect_names_the_host(monkeypatch):
    def connect(**parameters):
        raise OSError("unreachable")

    monkeypatch.setitem(
        sys.modules, "redshift_connector", SimpleNamespace(connect=connect)
    )
    with pytest.raises(RedshiftRuntimeException) as raised:
        RedshiftSession({"host": "h"}, transactional=True)
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_5
    assert "host=h" in str(raised.value)


@pytest.mark.parametrize("case_sensitive,value", [(False, "false"), (True, "true")])
def test_the_case_rule_is_set_on_the_session_outside_the_transaction(
    connections, case_sensitive, value
):
    session = RedshiftSession({"host": "h"}, transactional=True)
    session.keep_case(case_sensitive)
    (connection,) = connections
    assert connection.executed == [
        (f"SET enable_case_sensitive_identifier TO {value}",)
    ]
    assert connection.autocommit is False

