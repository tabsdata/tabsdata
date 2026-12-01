#
# Copyright 2026 Tabsdata Inc.
#

"""Fakes shared by the Redshift connector's tests: a session that records
the statements it is given and answers the catalog reads, and an S3 client
that keeps what is put in it."""

from __future__ import annotations

import contextlib
import re
from types import SimpleNamespace
from typing import Any

from tabsdatak.api import Secret
from tabsdatak.conn.common.types import AwsAccessSecretKey
from tabsdatak.conn.redshift import RedshiftDestConn, S3Location

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._staging import S3Staging

HOST = "wh.abc123.us-east-1.redshift.amazonaws.com"
SERVERLESS_HOST = "wg.123456789012.us-east-1.redshift-serverless.amazonaws.com"
BUCKET = "staging-bucket"
REGION = "us-east-1"
FUNCTION_ID = "fn1"
TRANSACTION_ID = "trx1"

_CREATE = re.compile(r'^CREATE TABLE IF NOT EXISTS "([^"]+)"\."([^"]+)" \((.*)\)$')
_ADD = re.compile(r'^ALTER TABLE "([^"]+)"\."([^"]+)" ADD COLUMN "([^"]+)" (.+)$')
_ALTER = re.compile(
    r'^ALTER TABLE "([^"]+)"\."([^"]+)" ALTER COLUMN "([^"]+)" TYPE (.+)$'
)
_DEFINITION = re.compile(r'"([^"]+)" ([^,]+(?:\(\d+(?:,\d+)?\))?)')


def conn(**kwargs: Any) -> RedshiftDestConn:
    fields: dict[str, Any] = dict(
        host=HOST,
        database="dev",
        copy_role="default",
        credentials=AwsAccessSecretKey(
            access_key_id=Secret("key"), secret_access_key=Secret("secret")
        ),
        cluster_identifier="wh",
        db_user="loader",
        staging=S3Location(bucket=BUCKET, region=REGION, base_path="/stage"),
    )
    fields.update(kwargs)
    return RedshiftDestConn(**fields)


def ctx() -> SimpleNamespace:
    return SimpleNamespace(function_id=FUNCTION_ID, transaction_id=TRANSACTION_ID)


class FakeSession:
    """Records every statement and keeps the tables they define, so the
    catalog reads that follow a ``CREATE`` or an ``ALTER`` see it."""

    def __init__(
        self,
        tables: dict[tuple[str, str], list[tuple[str, str]]] | None = None,
        *,
        transactional: bool = True,
    ) -> None:
        self.transactional = transactional
        self.tables = {name: list(columns) for name, columns in (tables or {}).items()}
        self.executed: list[str] = []
        self.autocommitted: list[str] = []
        self.stamped: set[tuple[str, str]] = set()
        self.fail_on: str | None = None
        self._autocommitting = False
        self.case_sensitive: bool | None = None
        self.committed = 0
        self.rolled_back = 0
        self.closed = False

    def keep_case(self, case_sensitive: bool) -> None:
        self.case_sensitive = case_sensitive

    @contextlib.contextmanager
    def autocommitting(self):
        self._autocommitting = True
        try:
            yield
        finally:
            self._autocommitting = False

    def execute(self, statement: str, parameters=None) -> None:
        if self.fail_on is not None and statement.startswith(self.fail_on):
            raise RuntimeError(f"refused: {statement}")
        self.executed.append(statement)
        if self._autocommitting or not self.transactional:
            self.autocommitted.append(statement)
        created = _CREATE.match(statement)
        if created:
            self.tables.setdefault(
                (created[1], created[2]),
                [(m[1], m[2]) for m in _DEFINITION.finditer(created[3])],
            )
        added = _ADD.match(statement)
        if added:
            self.tables[(added[1], added[2])].append((added[3], added[4]))
        altered = _ALTER.match(statement)
        if altered:
            columns = self.tables[(altered[1], altered[2])]
            columns[:] = [
                (name, altered[4] if name == altered[3] else type_)
                for name, type_ in columns
            ]

    def query(self, statement: str, parameters=None) -> list[tuple]:
        if "information_schema.tables" in statement:
            return [(1,)] if tuple(parameters) in self.tables else []
        if "information_schema.columns" in statement:
            return [
                (name, type_, None, None, None)
                for name, type_ in self.tables.get(tuple(parameters), [])
            ]
        if statement.startswith("SELECT 1 FROM"):
            table = statement.split()[3]
            return [(1,)] if (table, parameters[0]) in self.stamped else []
        return [(1,)]

    def commit(self) -> None:
        self.committed += 1

    def rollback(self) -> None:
        self.rolled_back += 1

    def close(self) -> None:
        self.closed = True


class FakeS3:
    """An S3 client over a dict of objects."""

    def __init__(self, region: str = REGION) -> None:
        self.region = region
        self.objects: dict[str, bytes] = {}
        self.deleted: list[list[str]] = []
        self.fail_upload: Exception | None = None

    def head_bucket(self, Bucket: str) -> dict:
        return {"BucketRegion": self.region}

    def upload_fileobj(self, data, bucket: str, key: str) -> None:
        if self.fail_upload is not None:
            raise self.fail_upload
        self.objects[key] = data.read()

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
        self.objects[Key] = Body

    def get_paginator(self, name: str):
        assert name == "list_objects_v2"
        client = self

        class _Paginator:
            def paginate(self, Bucket: str, Prefix: str):
                keys = sorted(key for key in client.objects if key.startswith(Prefix))
                yield {"Contents": [{"Key": key} for key in keys]} if keys else {}

        return _Paginator()

    def delete_objects(self, Bucket: str, Delete: dict) -> dict:
        keys = [item["Key"] for item in Delete["Objects"]]
        self.deleted.append(keys)
        for key in keys:
            self.objects.pop(key, None)
        return {}


def staging(client: FakeS3, monkeypatch, part_bytes: int = 64 * 1024 * 1024) -> S3Staging:
    monkeypatch.setattr(S3Staging, "client", lambda self: client)
    return S3Staging(
        bucket=BUCKET,
        region=REGION,
        base_path="/stage",
        folder=FUNCTION_ID,
        access_key_id="key",
        secret_access_key="secret",
        part_bytes=part_bytes,
    )
