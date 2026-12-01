#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import pytest

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._warehouse import RedshiftWarehouse
from test_tabsdatak.conn.redshift.support import FakeSession

pytestmark = pytest.mark.redshift

_ROLE = "arn:aws:iam::123456789012:role/redshift-copy"
_MANIFEST = "s3://staging-bucket/stage/fn1/trx1_0.manifest"
_COLUMNS = [("id", "BIGINT"), ("name", "VARCHAR(65535)")]


def _warehouse(session: FakeSession, role: str = _ROLE) -> RedshiftWarehouse:
    return RedshiftWarehouse(session, "public", role)


# --- Names -------------------------------------------------------------


@pytest.mark.parametrize(
    "table,parts",
    [
        ("t", ("public", "t")),
        ("T", ("public", "t")),
        ("S.T", ("s", "t")),
        ('"My Schema"."My Table"', ("my schema", "my table")),
        ('"public"."t"', ("public", "t")),
    ],
)
def test_a_name_is_completed_with_the_schema_and_lower_cased(table, parts):
    assert _warehouse(FakeSession()).parts(table) == parts


@pytest.mark.parametrize(
    "table,parts",
    [
        ("T", ("public", "t")),
        ('"My Schema"."My Table"', ("My Schema", "My Table")),
        ('S."T"', ("s", "T")),
    ],
)
def test_a_session_that_keeps_case_keeps_a_quoted_part(table, parts):
    warehouse = RedshiftWarehouse(FakeSession(), "public", _ROLE, case_sensitive=True)
    assert warehouse.parts(table) == parts
    assert warehouse.parts(warehouse.fqn(table)) == parts
    assert (warehouse.fold("Id"), _warehouse(FakeSession()).fold("Id")) == ("Id", "id")


def test_a_name_is_quoted_part_by_part():
    warehouse = _warehouse(FakeSession())
    assert warehouse.fqn("t") == '"public"."t"'
    assert warehouse.fqn('s."we""ird"') == '"s"."we""ird"'


# --- Catalog -----------------------------------------------------------


def test_a_table_is_looked_up_under_its_stored_name():
    warehouse = _warehouse(FakeSession({("public", "t"): _COLUMNS}))
    assert warehouse.table_exists("T")
    assert not warehouse.table_exists("s.t")
    assert warehouse.target_columns("T") == _COLUMNS


# --- Definition --------------------------------------------------------


def test_a_table_is_created_with_the_columns_of_the_batch():
    session = FakeSession()
    _warehouse(session).create_table("t", [("id", "BIGINT"), ("A b", "DATE")])
    assert session.executed == [
        'CREATE TABLE IF NOT EXISTS "public"."t" ("id" BIGINT, "A b" DATE)'
    ]


def test_a_stage_is_a_temporary_table_of_a_name_of_its_own():
    session = FakeSession()
    warehouse = _warehouse(session)
    first, second = warehouse.create_stage(_COLUMNS), warehouse.create_stage(_COLUMNS)
    assert first != second and first.startswith('"td_stage_')
    assert session.executed[0] == (
        f'CREATE TEMPORARY TABLE {first} ("id" BIGINT, "name" VARCHAR(65535))'
    )


# --- COPY --------------------------------------------------------------


@pytest.mark.parametrize(
    "role,clause", [(_ROLE, f"IAM_ROLE '{_ROLE}'"), ("default", "IAM_ROLE default")]
)
def test_a_copy_reads_the_manifest_as_parquet_with_the_role(role, clause):
    session = FakeSession()
    _warehouse(session, role).copy('"stg"', _MANIFEST, nested=False)
    assert session.executed == [
        f"COPY \"stg\" FROM '{_MANIFEST}' {clause} FORMAT AS PARQUET MANIFEST"
    ]


def test_a_copy_of_nested_columns_serializes_them_to_json():
    session = FakeSession()
    _warehouse(session).copy('"stg"', _MANIFEST, nested=True)
    assert session.executed[0].endswith("FORMAT AS PARQUET SERIALIZETOJSON MANIFEST")


# --- Load --------------------------------------------------------------


def test_files_with_the_layout_of_the_table_are_copied_straight_into_it():
    session = FakeSession({("public", "t"): [("ID", "BIGINT"), _COLUMNS[1]]})
    _warehouse(session).load("t", _COLUMNS, _MANIFEST, nested=False)
    (statement,) = session.executed
    assert statement.startswith('COPY "public"."t" FROM')


@pytest.mark.parametrize(
    "stored",
    [
        [("name", "VARCHAR(65535)"), ("id", "BIGINT")],
        [("id", "BIGINT"), ("name", "VARCHAR(65535)"), ("more", "DATE")],
        [("id", "INTEGER"), ("name", "VARCHAR(65535)")],
    ],
)
def test_files_of_another_layout_go_through_a_stage_by_column_name(stored):
    session = FakeSession({("public", "t"): stored})
    _warehouse(session).load("t", _COLUMNS, _MANIFEST, nested=False)
    create, copy, insert, drop = session.executed
    stage = create.split()[3]
    assert copy.startswith(f"COPY {stage} FROM")
    assert insert == (
        f'INSERT INTO "public"."t" ("id", "name") SELECT "id", "name" FROM {stage}'
    )
    assert drop == f"DROP TABLE IF EXISTS {stage}"


def test_a_transaction_empties_a_table_by_deleting_its_rows():
    session = FakeSession(transactional=True)
    _warehouse(session).empty("t")
    assert session.executed == ['DELETE FROM "public"."t"']


def test_without_a_transaction_a_table_is_truncated():
    session = FakeSession(transactional=False)
    _warehouse(session).empty("t")
    assert session.executed == ['TRUNCATE "public"."t"']


# --- Watermark ---------------------------------------------------------


def test_a_table_without_the_watermark_column_is_not_stamped():
    session = FakeSession({("public", "t"): _COLUMNS})
    warehouse = _warehouse(session)
    assert not warehouse.is_stamped("t", "wm", "trx1")
    assert not warehouse.is_stamped("missing", "wm", "trx1")


def test_a_table_holding_the_transaction_is_stamped():
    session = FakeSession({("public", "t"): [*_COLUMNS, ("wm", "VARCHAR(65535)")]})
    warehouse = _warehouse(session)
    assert not warehouse.is_stamped("t", "wm", "trx1")
    session.stamped.add(('"public"."t"', "trx1"))
    assert warehouse.is_stamped("t", "WM", "trx1")


def test_the_watermark_column_is_added_once():
    session = FakeSession({("public", "t"): _COLUMNS})
    warehouse = _warehouse(session)
    assert warehouse.ensure_watermark_column("t", "wm")
    assert not warehouse.ensure_watermark_column("t", "wm")
    assert session.executed == [
        'ALTER TABLE "public"."t" ADD COLUMN "wm" VARCHAR(65535)'
    ]
