#
# Copyright 2026 Tabsdata Inc.
#

"""The write path end to end, over a session and an S3 client that record
what they are asked: which statements a disposition runs, in which order,
and what is left in the staging folder."""

from __future__ import annotations

import polars as pl
import pytest

from tabsdatak.api import Secret
from tabsdatak.conn.common.sql.error import SqlCommonRuntimeException
from tabsdatak.conn.common.types import AwsAccessSecretKey
from tabsdatak.conn.redshift import MergeCfg

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _impl

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._staging import S3Staging
from tabsdatak.conn.redshift.error import (
    RedshiftErrorCode,
    RedshiftRuntimeException,
)
from test_tabsdatak.conn.redshift.support import (
    BUCKET,
    HOST,
    SERVERLESS_HOST,
    FakeS3,
    FakeSession,
    conn,
    ctx,
)

pytestmark = pytest.mark.redshift

_T = ("public", "t")
_MANIFEST = f"s3://{BUCKET}/stage/fn1/trx1_{{}}.manifest"


def _rows() -> pl.LazyFrame:
    return pl.LazyFrame({"id": [1, 2], "name": ["a", "b"]})


def _changes(*records: tuple) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "id": [record[0] for record in records],
            "op": [record[1] for record in records],
            "name": [record[2] for record in records],
        },
        schema={"id": pl.Int64, "op": pl.String, "name": pl.String},
    )


def _write(monkeypatch, frames, tables=None, session=None, client=None, **kwargs):
    session = session or FakeSession(
        tables, transactional=kwargs.get("transactional", True)
    )
    client = client or FakeS3()
    seen: dict = {}

    def make_session(parameters, *, transactional):
        seen["parameters"] = parameters
        assert transactional is session.transactional
        return session

    monkeypatch.setattr(_impl, "RedshiftSession", make_session)
    monkeypatch.setattr(S3Staging, "client", lambda self: client)
    fields = dict(
        conn=conn(),
        target_tables=["t"],
        if_table_exists="append",
        schema_evolution="strict",
        transactional=True,
        merge_mode="redshift",
        case_sensitive=False,
        staging_file_mb=100,
        ctx=ctx(),
    )
    fields.update(kwargs)
    try:
        _impl.write_all_tables(_impl.RedshiftWriteCfg(**fields), frames)
    finally:
        seen["session"], seen["client"] = session, client
    return session, client, seen


# --- Connection ---------------------------------------------------------


def test_a_provisioned_cluster_is_named_with_its_identifier_and_user():
    parameters = _impl.connection_parameters(
        conn(conn_cfg={"redshift_connector.timeout": 30, "botocore.read_timeout": 5})
    )
    assert parameters == {
        "timeout": 30,
        "host": HOST,
        "port": 5439,
        "database": "dev",
        "iam": True,
        "access_key_id": "key",
        "secret_access_key": "secret",
        "region": "us-east-1",
        "max_prepared_statements": 0,
        "cluster_identifier": "wh",
        "db_user": "loader",
    }


@pytest.mark.parametrize(
    "fields,missing",
    [
        (dict(cluster_identifier=None), "cluster_identifier"),
        (dict(db_user=None), "db_user"),
        (dict(cluster_identifier=None, db_user=None), "cluster_identifier, db_user"),
    ],
)
def test_a_provisioned_cluster_needs_both(fields, missing):
    with pytest.raises(RedshiftRuntimeException) as raised:
        _impl.connection_parameters(conn(**fields))
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_11
    assert f"RedshiftDestConn.{missing} must be set" in str(raised.value)


def test_a_serverless_workgroup_takes_neither(caplog):
    parameters = _impl.connection_parameters(
        conn(host=SERVERLESS_HOST, cluster_identifier=None, db_user=None)
    )
    assert parameters["iam"] is True and parameters["host"] == SERVERLESS_HOST
    assert "cluster_identifier" not in parameters and "db_user" not in parameters
    assert "user" not in parameters and "password" not in parameters
    assert caplog.records == []


def test_a_serverless_workgroup_warns_of_what_it_does_not_use(caplog):
    parameters = _impl.connection_parameters(conn(host=SERVERLESS_HOST))
    assert "cluster_identifier" not in parameters and "db_user" not in parameters
    (record,) = caplog.records
    assert record.levelname == "WARNING"
    assert "cluster_identifier, db_user" in record.getMessage()
    assert "are not used" in record.getMessage()


def test_only_the_field_that_is_set_is_warned_of(caplog):
    _impl.connection_parameters(conn(host=SERVERLESS_HOST, cluster_identifier=None))
    assert "RedshiftDestConn.db_user apply" in caplog.records[0].getMessage()


def test_a_host_that_cannot_say_so_is_serverless_by_conn_cfg():
    custom = conn(
        host="warehouse.example.com",
        cluster_identifier=None,
        db_user=None,
        conn_cfg={
            "redshift_connector.is_serverless": True,
            "redshift_connector.serverless_work_group": "wg",
        },
    )
    assert _impl.is_serverless(custom)
    parameters = _impl.connection_parameters(custom)
    assert parameters["is_serverless"] is True
    assert parameters["serverless_work_group"] == "wg"
    assert not _impl.is_serverless(conn(host="warehouse.example.com"))


def test_the_files_are_staged_with_the_connection_credentials():
    staging = _impl.build_staging(conn(), "fn1", 16)
    assert (staging.access_key_id, staging.secret_access_key) == ("key", "secret")


def test_conn_cfg_reaches_the_s3_client_and_its_config():
    staging = _impl.build_staging(
        conn(
            conn_cfg={
                "boto3.endpoint_url": "http://localhost:9000",
                "botocore.retries": {"max_attempts": 9},
                "botocore.connect_timeout": 3,
                "redshift_connector.timeout": 30,
            }
        ),
        "fn1",
        16,
    )
    assert staging.client_kwargs == {"endpoint_url": "http://localhost:9000"}
    assert staging.config_kwargs == {
        "retries": {"max_attempts": 9},
        "connect_timeout": 3,
    }
    assert staging.part_bytes == 16 * 1024 * 1024
    assert (staging.folder, staging.prefix()) == ("fn1", "stage/fn1/")


# --- Append and replace --------------------------------------------------


def test_an_append_creates_a_missing_table_and_copies_into_it(monkeypatch):
    session, client, _ = _write(monkeypatch, [_rows()])
    assert session.executed == [
        'CREATE TABLE IF NOT EXISTS "public"."t" ("id" BIGINT, "name" VARCHAR(65535))',
        f"COPY \"public\".\"t\" FROM '{_MANIFEST.format(0)}' IAM_ROLE default"
        " FORMAT AS PARQUET MANIFEST",
    ]
    assert (session.committed, session.rolled_back, session.closed) == (1, 0, True)
    assert client.objects == {}


def test_the_staging_folder_is_cleared_before_and_after(monkeypatch):
    client = FakeS3()
    client.objects["stage/fn1/left_0.manifest"] = b"left by a failed run"
    _write(monkeypatch, [_rows()], client=client)
    first, second = client.deleted
    assert first == ["stage/fn1/left_0.manifest"]
    assert second == ["stage/fn1/trx1_0.manifest", "stage/fn1/trx1_0_00000.parquet"]


def test_a_replace_deletes_the_rows_inside_the_transaction(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows()],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        if_table_exists="replace",
    )
    assert [statement.split()[0] for statement in session.executed] == [
        "DELETE",
        "COPY",
    ]
    assert session.committed == 1


def test_a_replace_without_a_transaction_truncates(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows()],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        if_table_exists="replace",
        transactional=False,
    )
    assert session.executed[0] == 'TRUNCATE "public"."t"'


def test_a_replace_with_no_rows_only_empties_the_table(monkeypatch):
    session, client, _ = _write(
        monkeypatch,
        [_rows().head(0)],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        if_table_exists="replace",
    )
    assert session.executed == ['DELETE FROM "public"."t"']
    assert client.deleted == []


def test_a_table_with_another_layout_is_loaded_by_column_name(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows()],
        tables={_T: [("name", "VARCHAR(65535)"), ("id", "BIGINT"), ("x", "DATE")]},
    )
    assert [statement.split()[0] for statement in session.executed] == [
        "CREATE",
        "COPY",
        "INSERT",
        "DROP",
    ]


def test_update_adds_the_column_before_the_load(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows()],
        tables={_T: [("id", "BIGINT")]},
        schema_evolution="update",
    )
    assert session.executed[0] == (
        'ALTER TABLE "public"."t" ADD COLUMN "name" VARCHAR(65535)'
    )
    assert session.executed[1].startswith('COPY "public"."t"')


def test_update_lengthens_a_varchar_ahead_of_the_transaction(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows().with_columns(pl.lit("too long for it").alias("name"))],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(4)")]},
        schema_evolution="update",
    )
    lengthening = 'ALTER TABLE "public"."t" ALTER COLUMN "name" TYPE VARCHAR(65535)'
    assert session.executed[0] == lengthening
    assert session.autocommitted == [lengthening]
    assert session.executed[1].startswith('COPY "public"."t"')


def test_strict_lengthens_nothing(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows().with_columns(pl.lit("too long for it").alias("name"))],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(4)")]},
    )
    assert session.autocommitted == []
    assert not any("ALTER" in statement for statement in session.executed)


def test_a_merge_lengthens_a_varchar_but_never_for_the_marker(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_changes((1, "i", "too long for it"))],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(4)"), ("op", "VARCHAR(1)")]},
        if_table_exists="merge",
        merge_cfgs=[MergeCfg(on=["id"], op_column="OP")],
        schema_evolution="update",
    )
    assert session.autocommitted == [
        'ALTER TABLE "public"."t" ALTER COLUMN "name" TYPE VARCHAR(65535)'
    ]


def test_a_refused_batch_rolls_back_and_clears_the_staging_folder(monkeypatch):
    session = FakeSession({_T: [("id", "BIGINT")]})
    client = FakeS3()
    with pytest.raises(SqlCommonRuntimeException):
        _write(monkeypatch, [_rows()], session=session, client=client)
    assert (session.committed, session.rolled_back, session.closed) == (0, 1, True)
    assert session.executed == []
    assert client.objects == {}


def test_a_failed_load_rolls_back_every_table(monkeypatch):
    session = FakeSession()
    session.fail_on = 'COPY "public"."b"'
    with pytest.raises(RuntimeError):
        _write(
            monkeypatch,
            [_rows(), _rows()],
            session=session,
            target_tables=["a", "b"],
        )
    assert (session.committed, session.rolled_back) == (0, 1)


def test_every_batch_is_staged_before_a_table_is_touched(monkeypatch):
    client = FakeS3()
    client.fail_upload = RuntimeError("boom")
    session = FakeSession()
    with pytest.raises(RuntimeError):
        _write(monkeypatch, [_rows()], session=session, client=client)
    assert session.executed == []


def test_each_table_is_staged_under_its_own_name(monkeypatch):
    session, _, _ = _write(
        monkeypatch, [_rows(), _rows()], target_tables=["a", "s.b"]
    )
    copies = [s for s in session.executed if s.startswith("COPY")]
    assert _MANIFEST.format(0) in copies[0] and '"public"."a"' in copies[0]
    assert _MANIFEST.format(1) in copies[1] and '"s"."b"' in copies[1]


def test_a_bucket_in_another_region_fails_before_connecting(monkeypatch):
    made = []
    monkeypatch.setattr(_impl, "RedshiftSession", lambda *a, **k: made.append(1))
    monkeypatch.setattr(S3Staging, "client", lambda self: FakeS3(region="eu-west-1"))
    cfg = _impl.RedshiftWriteCfg(
        conn=conn(),
        target_tables=["t"],
        if_table_exists="append",
        schema_evolution="strict",
        transactional=True,
        merge_mode="redshift",
        case_sensitive=False,
        staging_file_mb=100,
        ctx=ctx(),
    )
    with pytest.raises(RedshiftRuntimeException) as raised:
        _impl.write_all_tables(cfg, [_rows()])
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_20
    assert made == []


# --- Case ---------------------------------------------------------------


def test_the_session_lowers_case_unless_told_to_keep_it(monkeypatch):
    session, _, _ = _write(monkeypatch, [_rows()])
    assert session.case_sensitive is False
    session, _, _ = _write(monkeypatch, [_rows()], case_sensitive=True)
    assert session.case_sensitive is True


def test_a_session_that_keeps_case_writes_the_names_as_they_are(monkeypatch):
    frame = pl.LazyFrame({"Id": [1], "ID": [2]})
    session, _, _ = _write(
        monkeypatch, [frame], target_tables=['"My Table"'], case_sensitive=True
    )
    assert session.executed[0] == (
        'CREATE TABLE IF NOT EXISTS "public"."My Table" ("Id" BIGINT, "ID" BIGINT)'
    )
    with pytest.raises(RedshiftRuntimeException) as raised:
        _write(monkeypatch, [frame])
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_24


def test_a_merge_in_a_session_that_keeps_case_matches_names_exactly(monkeypatch):
    frame = pl.LazyFrame({"Id": [1], "Op": ["i"], "name": ["a"]})
    session, _, _ = _write(
        monkeypatch,
        [frame],
        tables={_T: [("Id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        if_table_exists="merge",
        merge_cfgs=[MergeCfg(on=['"Id"'], op_column='"Op"')],
        case_sensitive=True,
    )
    merge = next(s for s in session.executed if s.startswith("MERGE"))
    assert 'ON "t"."Id" = source."Id"' in merge
    with pytest.raises(RedshiftRuntimeException) as raised:
        _write(
            monkeypatch,
            [frame],
            tables={_T: [("Id", "BIGINT"), ("name", "VARCHAR(65535)")]},
            if_table_exists="merge",
            merge_cfgs=[MergeCfg(on=["Id"], op_column='"Op"')],
            case_sensitive=True,
        )
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_27


# --- Watermark ----------------------------------------------------------


def test_an_append_stamps_the_rows_and_gives_the_table_the_column(monkeypatch):
    session, _, _ = _write(
        monkeypatch,
        [_rows()],
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        watermark_column="wm",
    )
    assert session.executed[0] == (
        'ALTER TABLE "public"."t" ADD COLUMN "wm" VARCHAR(65535)'
    )
    assert session.executed[1].startswith('COPY "public"."t"')


def test_an_append_already_stamped_writes_nothing(monkeypatch):
    session = FakeSession(
        {_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)"), ("wm", "VARCHAR(65535)")]}
    )
    session.stamped.add(('"public"."t"', "trx1"))
    _, client, _ = _write(
        monkeypatch, [_rows()], session=session, watermark_column="wm"
    )
    assert session.executed == []
    assert client.deleted == []


# --- Merge --------------------------------------------------------------


def _merge(monkeypatch, frame, tables=None, **kwargs):
    return _write(
        monkeypatch,
        [frame],
        tables=tables,
        if_table_exists="merge",
        merge_cfgs=[MergeCfg(on=["ID"], op_column="op")],
        **kwargs,
    )


def test_a_merge_stages_the_batch_then_deletes_and_merges(monkeypatch):
    session, client, _ = _merge(
        monkeypatch,
        _changes((1, "i", "a"), (2, "u", "b"), (3, "d", None)),
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
    )
    create, copy, delete, merge, drop = session.executed
    stage = create.split()[3]
    assert create == (
        f'CREATE TEMPORARY TABLE {stage} ("id" BIGINT, "op" VARCHAR(65535),'
        ' "name" VARCHAR(65535))'
    )
    assert copy.startswith(f"COPY {stage} FROM '{_MANIFEST.format(0)}'")
    assert delete == (
        f'DELETE FROM "public"."t" WHERE EXISTS (SELECT 1 FROM {stage} AS source'
        ' WHERE "t"."id" = source."id" AND LOWER(source."op") = \'d\')'
    )
    assert merge == (
        f'MERGE INTO "public"."t" USING (SELECT "id", "name" FROM {stage} AS source'
        " WHERE LOWER(source.\"op\") IN ('i', 'u')) AS source"
        ' ON "t"."id" = source."id"'
        ' WHEN MATCHED THEN UPDATE SET "name" = source."name"'
        ' WHEN NOT MATCHED THEN INSERT ("id", "name")'
        ' VALUES (source."id", source."name")'
    )
    assert drop == f"DROP TABLE IF EXISTS {stage}"
    assert session.committed == 1
    assert client.objects == {}


def test_the_sql_mode_updates_and_inserts_each_by_its_own_marker(monkeypatch):
    session, _, _ = _merge(
        monkeypatch,
        _changes((1, "i", "a"), (2, "u", "b"), (3, "d", None)),
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        merge_mode="sql",
    )
    _, _, delete, update, insert, _ = session.executed
    stage = session.executed[0].split()[3]
    assert delete.startswith('DELETE FROM "public"."t" WHERE EXISTS')
    assert update == (
        f'UPDATE "public"."t" SET "name" = source."name" FROM {stage} AS source'
        ' WHERE "t"."id" = source."id" AND LOWER(source."op") = \'u\''
    )
    assert insert == (
        f'INSERT INTO "public"."t" ("id", "name") SELECT "id", "name" FROM {stage}'
        " AS source WHERE LOWER(source.\"op\") = 'i' AND NOT EXISTS"
        ' (SELECT 1 FROM "public"."t" WHERE "t"."id" = source."id")'
    )
    assert not any(statement.startswith("MERGE") for statement in session.executed)


def test_a_merge_creates_a_missing_target_without_the_marker(monkeypatch):
    session, _, _ = _merge(monkeypatch, _changes((1, "i", "a")))
    assert (
        'CREATE TABLE IF NOT EXISTS "public"."t" ("id" BIGINT, "name" VARCHAR(65535))'
        in session.executed
    )


def test_a_batch_that_resets_deletes_the_rows_and_inserts_the_batch(monkeypatch):
    session, _, _ = _merge(
        monkeypatch,
        _changes((1, "u", "a"), (None, "l", None), (2, "i", "b")),
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
    )
    stage = session.executed[0].split()[3]
    assert session.executed[2:4] == [
        'DELETE FROM "public"."t"',
        f'INSERT INTO "public"."t" ("id", "name") SELECT "id", "name" FROM {stage}',
    ]


def test_a_reset_without_a_transaction_truncates(monkeypatch):
    session, _, _ = _merge(
        monkeypatch,
        _changes((None, "t", None)),
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        transactional=False,
    )
    assert 'TRUNCATE "public"."t"' in session.executed
    # Nothing follows the reset, so nothing is staged or copied.
    assert not any(statement.startswith("COPY") for statement in session.executed)


def test_a_merge_under_update_adds_the_column_and_writes_it(monkeypatch):
    session, _, _ = _merge(
        monkeypatch,
        _changes((1, "i", "a")),
        tables={_T: [("id", "BIGINT")]},
        schema_evolution="update",
    )
    assert 'ALTER TABLE "public"."t" ADD COLUMN "name" VARCHAR(65535)' in (
        session.executed
    )
    assert not any('ADD COLUMN "op"' in statement for statement in session.executed)
    merge = next(s for s in session.executed if s.startswith("MERGE"))
    assert 'UPDATE SET "name" = source."name"' in merge


def test_a_merge_stamps_its_rows_with_the_watermark(monkeypatch):
    session, _, _ = _merge(
        monkeypatch,
        _changes((1, "i", "a")),
        tables={_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)")]},
        watermark_column="wm",
    )
    assert '"wm" VARCHAR(65535)' in session.executed[0]
    assert 'ALTER TABLE "public"."t" ADD COLUMN "wm" VARCHAR(65535)' in (
        session.executed
    )
    merge = next(s for s in session.executed if s.startswith("MERGE"))
    assert '"wm" = source."wm"' in merge


def test_a_merge_already_stamped_writes_nothing(monkeypatch):
    session = FakeSession(
        {_T: [("id", "BIGINT"), ("name", "VARCHAR(65535)"), ("wm", "VARCHAR(65535)")]}
    )
    session.stamped.add(('"public"."t"', "trx1"))
    _merge(monkeypatch, _changes((1, "i", "a")), session=session, watermark_column="wm")
    assert session.executed == []


@pytest.mark.parametrize(
    "frame,code",
    [
        (pl.LazyFrame({"id": [1], "name": ["a"]}), RedshiftErrorCode.REDSHIFT_26),
        (pl.LazyFrame({"op": ["i"], "name": ["a"]}), RedshiftErrorCode.REDSHIFT_27),
        (
            pl.LazyFrame({"id": [1], "ID": [1], "op": ["i"]}),
            RedshiftErrorCode.REDSHIFT_28,
        ),
    ],
)
def test_a_batch_the_merge_cannot_read_is_refused(monkeypatch, frame, code):
    with pytest.raises(RedshiftRuntimeException) as raised:
        _merge(monkeypatch, frame, tables={_T: [("id", "BIGINT")]})
    assert raised.value.api_error is code
