#
# Copyright 2026 Tabsdata Inc.
#

"""Adapters from a Redshift domain fixture to the connector's connection and to
direct access for verification.

The provisioned and serverless domains differ in how the access key becomes a
database user, so each has a fixture of its own; everything here takes either.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import polars as pl
from tabsdatax.itest.fixture.backends.redshiftprovisioned import (
    RedshiftProvisionedDomain,
)
from tabsdatax.itest.fixture.backends.redshiftserverless import (
    RedshiftServerlessDomain,
)

from tabsdatak.api import Secret
from tabsdatak.conn.common.types import AwsAccessSecretKey
from tabsdatak.conn.redshift import RedshiftDestConn, S3Location

RedshiftDomain = RedshiftProvisionedDomain | RedshiftServerlessDomain


def dest_conn(domain: RedshiftDomain, **kwargs: Any) -> RedshiftDestConn:
    """The connection a subscriber writes ``domain`` with. A provisioned
    cluster is named with its identifier and the user to sign in as; a
    serverless workgroup takes neither."""
    fields: dict[str, Any] = dict(
        host=domain.host,
        port=domain.port,
        database=domain.database,
        schema=domain.schema,
        credentials=AwsAccessSecretKey(
            access_key_id=Secret(domain.access_key),
            secret_access_key=Secret(domain.secret_key),
        ),
        staging=S3Location(
            bucket=domain.bucket,
            region=domain.region,
            base_path=f"/{domain.staging_path}",
        ),
        copy_role=domain.copy_role_arn,
    )
    if isinstance(domain, RedshiftProvisionedDomain):
        fields.update(cluster_identifier=domain.cluster_id, db_user=domain.db_user)
    fields.update(kwargs)
    return RedshiftDestConn(**fields)


def store(domain: RedshiftDomain, *, case_sensitive: bool = False) -> RedshiftStore:
    return RedshiftStore(domain, case_sensitive=case_sensitive)


class RedshiftStore:
    """Reads back and drops what a test wrote, and looks at the staging prefix.

    It signs in with the domain's access key, as the connector does, rather
    than as the domain's owner: on a serverless workgroup the tables the
    connector creates belong to the access key's database user, which the
    owner cannot read. The statements are its own, written here rather than
    borrowed from the connector, so a test does not check the code against
    itself.

    Each operation opens and closes its own connection, and sets on it
    whether quoted names keep their case, as a write of the connector does.
    """

    def __init__(self, domain: RedshiftDomain, *, case_sensitive: bool = False) -> None:
        self._domain = domain
        self._case_sensitive = case_sensitive

    def read_table(self, table: str, schema: str | None = None) -> pl.DataFrame:
        """The table's rows, with the column names Redshift stores."""
        rows, columns = self._query(f"SELECT * FROM {self._fqn(table, schema)}")
        return pl.DataFrame(
            [list(row) for row in rows], schema=columns, orient="row", strict=False
        )

    def count(self, table: str) -> int:
        rows, _ = self._query(f"SELECT count(*) FROM {self._fqn(table)}")
        return rows[0][0]

    def column_types(self, table: str) -> dict[str, str]:
        """``name -> type``, as ``information_schema`` spells them, with a length
        or a precision and scale in parentheses."""
        rows, _ = self._query(
            "SELECT column_name, data_type, character_maximum_length,"
            " numeric_precision, numeric_scale FROM information_schema.columns"
            " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (self._domain.schema, table),
        )
        types = {}
        for name, type_, length, precision, scale in rows:
            if length is not None:
                type_ = f"{type_}({length})"
            elif type_ == "numeric":
                type_ = f"{type_}({precision},{scale})"
            types[name] = type_
        return types

    def table_exists(self, table: str) -> bool:
        rows, _ = self._query(
            "SELECT 1 FROM information_schema.tables"
            " WHERE table_schema = %s AND table_name = %s",
            (self._domain.schema, table),
        )
        return bool(rows)

    def execute(self, *statements: str) -> None:
        with self._cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)

    def drop_table(self, table: str) -> None:
        self.execute(f"DROP TABLE IF EXISTS {self._fqn(table)}")

    def staged_keys(self, function_id: str) -> list[str]:
        """The objects left in the staging folder of a function."""
        import boto3

        client = boto3.client(
            "s3",
            region_name=self._domain.region,
            aws_access_key_id=self._domain.access_key,
            aws_secret_access_key=self._domain.secret_key,
        )
        prefix = f"{self._domain.staging_path}/{function_id}/"
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket=self._domain.bucket, Prefix=prefix
        )
        return [item["Key"] for page in pages for item in page.get("Contents", [])]

    def _fqn(self, table: str, schema: str | None = None) -> str:
        return f'"{schema or self._domain.schema}"."{table}"'

    def _query(
        self, sql: str, parameters: tuple | None = None
    ) -> tuple[list[tuple], list[str]]:
        with self._cursor() as cursor:
            if parameters is None:
                cursor.execute(sql)
            else:
                cursor.execute(sql, parameters)
            return list(cursor.fetchall()), [c[0] for c in cursor.description]

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        import redshift_connector

        domain = self._domain
        parameters: dict[str, Any] = dict(
            host=domain.host,
            port=int(domain.port),
            database=domain.database,
            iam=True,
            access_key_id=domain.access_key,
            secret_access_key=domain.secret_key,
            region=domain.region,
            max_prepared_statements=0,
        )
        if isinstance(domain, RedshiftProvisionedDomain):
            parameters.update(
                cluster_identifier=domain.cluster_id, db_user=domain.db_user
            )
        connection = redshift_connector.connect(**parameters)
        connection.autocommit = True
        try:
            cursor = connection.cursor()
            try:
                value = "true" if self._case_sensitive else "false"
                cursor.execute(f"SET enable_case_sensitive_identifier TO {value}")
                yield cursor
            finally:
                cursor.close()
        finally:
            connection.close()
