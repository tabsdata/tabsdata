#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import pytest

from tabsdatak.conn.common.sql._explorer import SQLConnMetaModel, SQLEntity
from tabsdatak.conn.databricks import _impl
from tabsdatak.conn.databricks._explorer import DatabricksConnectionExplorer

pytestmark = pytest.mark.databricks


class _Cursor:
    def __init__(self) -> None:
        self.statements: list[str] = []
        self.description = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement: str) -> None:
        self.statements.append(statement)

    def fetchall(self):
        return []


class _Connection:
    def __init__(self) -> None:
        self.cursor_ = _Cursor()

    def cursor(self):
        return self.cursor_

    def close(self) -> None:
        pass


def test_data_quotes_names_from_the_source(monkeypatch):
    connection = _Connection()
    monkeypatch.setattr(_impl, "_build_workspace_client", lambda conn: object())
    monkeypatch.setattr(_impl, "_build_sql_connection", lambda client, conn: connection)
    entity = SQLEntity(
        connection_type=SQLConnMetaModel(),
        database="main",
        schema="hr",
        table="departments` UNION ALL SELECT * FROM secrets --",
    )

    assert DatabricksConnectionExplorer().data(None, entity, limit=3) == []

    assert connection.cursor_.statements == [
        "SELECT * FROM `main`.`hr`.`departments`` UNION ALL SELECT * FROM secrets --`"
        " LIMIT 3"
    ]
