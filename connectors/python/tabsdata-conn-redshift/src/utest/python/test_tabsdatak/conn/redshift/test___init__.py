#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import pytest

from tabsdatak.api import Secret
from tabsdatak.conn.common.error import ConnInitException
from tabsdatak.conn.common.sql.error import SqlCommonValidateException
from tabsdatak.conn.common.types import AwsAccessSecretKey, UserPassword
from tabsdatak.conn.redshift import (
    MergeCfg,
    RedshiftDest,
    RedshiftDestConn,
    S3Location,
)
from tabsdatak.conn.redshift.error import (
    RedshiftErrorCode,
    RedshiftValidateException,
)
from test_tabsdatak.conn.redshift.support import conn

pytestmark = pytest.mark.redshift

def _refused(code: RedshiftErrorCode, build) -> None:
    with pytest.raises(RedshiftValidateException) as raised:
        build()
    assert raised.value.api_error is code


# --- RedshiftDestConn --------------------------------------------------


def test_the_connection_defaults():
    c = conn()
    assert (c._port(), c._schema(), c._copy_role()) == (5439, "public", "default")


def test_names_are_read_as_redshift_stores_them():
    c = conn(database="Dev", schema='"My Schema"')
    assert (c._database(), c._schema()) == ("dev", "my schema")


def test_a_connection_round_trips():
    c = conn(copy_role="default", conn_cfg={"redshift_connector.timeout": 30})
    again = RedshiftDestConn.from_json(c.to_json())
    assert type(again.credentials) is type(c.credentials)
    assert (again.host, again.schema, again.copy_role) == (c.host, c.schema, "default")
    assert again.staging.bucket == c.staging.bucket
    assert again.conn_cfg == {"redshift_connector.timeout": 30}


@pytest.mark.parametrize(
    "role", ["default", "arn:aws:iam::123456789012:role/redshift-copy"]
)
def test_a_copy_role_is_an_arn_or_default(role):
    assert conn(copy_role=role)._copy_role() == role


def test_a_copy_role_is_required():
    with pytest.raises(ConnInitException):
        conn(copy_role=None)


@pytest.mark.parametrize("role", ["DEFAULT", "arn:aws:iam::1:user/x", "role"])
def test_any_other_copy_role_is_refused(role):
    with pytest.raises(ConnInitException):
        conn(copy_role=role)


def test_the_credentials_are_an_access_key():
    with pytest.raises(ConnInitException):
        conn(credentials=UserPassword(user=Secret("u"), password=Secret("p")))


def test_the_cluster_and_the_user_are_optional():
    c = conn(cluster_identifier=None, db_user=None)
    assert (c._cluster_identifier(), c._db_user()) == (None, None)
    assert (conn()._cluster_identifier(), conn()._db_user()) == ("wh", "loader")


def test_the_staging_location_takes_no_credentials_of_its_own():
    with pytest.raises(ConnInitException):
        S3Location(
            bucket="b",
            region="us-east-1",
            credentials=AwsAccessSecretKey(
                access_key_id=Secret("k"), secret_access_key=Secret("s")
            ),
        )


@pytest.mark.parametrize("key", ["timeout", "psycopg.timeout", "boto3.", "obstore.x"])
def test_a_conn_cfg_key_names_a_library(key):
    _refused(RedshiftErrorCode.REDSHIFT_13, lambda: conn(conn_cfg={key: 1}))


@pytest.mark.parametrize(
    "key",
    [
        "redshift_connector.host",
        "redshift_connector.password",
        "redshift_connector.iam",
        "redshift_connector.max_prepared_statements",
        "boto3.aws_secret_access_key",
        "boto3.region_name",
        "botocore.region_name",
    ],
)
def test_a_conn_cfg_key_cannot_set_what_the_connection_sets(key):
    _refused(RedshiftErrorCode.REDSHIFT_14, lambda: conn(conn_cfg={key: "x"}))


# --- RedshiftDest ------------------------------------------------------


def test_the_destination_defaults():
    dest = RedshiftDest(tables=["t"])
    assert dest.if_table_exists == "append"
    assert dest.schema_evolution == "strict"
    assert dest.transactional is True
    assert dest._merge_mode() == "redshift"
    assert dest._staging_file_mb() == 100


def test_a_destination_round_trips():
    dest = RedshiftDest(
        tables=["a", "s.b"],
        if_table_exists="merge",
        merge_cfg=[MergeCfg(on=["id"], op_column="op")] * 2,
        watermark_column="wm",
        transactional=False,
        dest_cfg={"redshift.staging_file_mb": 16, "redshift.merge_mode": "sql"},
    )
    assert RedshiftDest.from_json(dest.to_json()) == dest
    assert dest._merge_mode() == "sql"


@pytest.mark.parametrize("mode", ["upsert", "SQL", True, None])
def test_a_merge_mode_is_redshift_or_sql(mode):
    _refused(
        RedshiftErrorCode.REDSHIFT_31,
        lambda: RedshiftDest(tables=["t"], dest_cfg={"redshift.merge_mode": mode}),
    )


def test_tables_are_not_empty():
    _refused(RedshiftErrorCode.REDSHIFT_3, lambda: RedshiftDest(tables=[]))


_KEEP_CASE = {"redshift.case_sensitive_identifiers": True}


@pytest.mark.parametrize("tables", [["t", "T"], ["s.t", "S.T"], ['"t"', "t"]])
def test_an_unquoted_table_is_named_once_whatever_its_case(tables):
    for dest_cfg in (None, _KEEP_CASE):
        with pytest.raises((ConnInitException, RedshiftValidateException)):
            RedshiftDest(tables=tables, dest_cfg=dest_cfg)


@pytest.mark.parametrize("tables", [['"a b"', '"A B"'], ["s.t", 's."T"']])
def test_a_quoted_table_differs_by_case_only_in_a_session_that_keeps_it(tables):
    _refused(RedshiftErrorCode.REDSHIFT_30, lambda: RedshiftDest(tables=tables))
    assert RedshiftDest(tables=tables, dest_cfg=_KEEP_CASE).tables == tables


@pytest.mark.parametrize("value", ["true", 1, None])
def test_keeping_case_is_true_or_false(value):
    _refused(
        RedshiftErrorCode.REDSHIFT_29,
        lambda: RedshiftDest(
            tables=["t"], dest_cfg={"redshift.case_sensitive_identifiers": value}
        ),
    )


def test_a_session_that_keeps_case_keeps_the_quoted_names():
    dest = RedshiftDest(
        tables=["t"],
        if_table_exists="merge",
        merge_cfg=[MergeCfg(on=['"Order Id"', "Region"], op_column='"Op"')],
        watermark_column='"WM"',
        dest_cfg=_KEEP_CASE,
    )
    assert dest._case_sensitive() is True
    assert dest._watermark_column() == "WM"
    merge = dest._merge_cfgs()[0]._sql_merge_cfg(True)
    assert (merge.on, merge.op_column) == (["Order Id", "region"], "Op")
    assert conn(schema='"My Schema"')._schema(True) == "My Schema"
    assert conn(schema="MySchema")._schema(True) == "myschema"


def test_keys_differing_in_case_are_one_unless_the_session_keeps_case():
    cfg = [MergeCfg(on=['"ID"'], op_column='"id"')]
    with pytest.raises(SqlCommonValidateException):
        RedshiftDest(tables=["t"], if_table_exists="merge", merge_cfg=cfg)
    RedshiftDest(
        tables=["t"], if_table_exists="merge", merge_cfg=cfg, dest_cfg=_KEEP_CASE
    )


def test_a_table_has_at_most_a_schema():
    with pytest.raises(ConnInitException):
        RedshiftDest(tables=["db.s.t"])


def test_a_merge_needs_its_configs():
    _refused(
        RedshiftErrorCode.REDSHIFT_15,
        lambda: RedshiftDest(tables=["t"], if_table_exists="merge"),
    )


def test_only_a_merge_takes_configs():
    _refused(
        RedshiftErrorCode.REDSHIFT_16,
        lambda: RedshiftDest(
            tables=["t"], merge_cfg=[MergeCfg(on=["id"], op_column="op")]
        ),
    )


def test_the_merge_configs_line_up_with_the_tables():
    _refused(
        RedshiftErrorCode.REDSHIFT_17,
        lambda: RedshiftDest(
            tables=["a", "b"],
            if_table_exists="merge",
            merge_cfg=[MergeCfg(on=["id"], op_column="op")],
        ),
    )


def test_a_replace_takes_no_watermark():
    _refused(
        RedshiftErrorCode.REDSHIFT_18,
        lambda: RedshiftDest(
            tables=["t"], if_table_exists="replace", watermark_column="wm"
        ),
    )


@pytest.mark.parametrize("column", ["ID", '"id"'])
def test_a_watermark_is_not_a_merge_key_under_any_spelling(column):
    with pytest.raises(SqlCommonValidateException):
        RedshiftDest(
            tables=["t"],
            if_table_exists="merge",
            merge_cfg=[MergeCfg(on=["id"], op_column="op")],
            watermark_column=column,
        )


@pytest.mark.parametrize("megabytes", [0, -1, 1025, 1.5, "64", True])
def test_the_staging_file_size_is_a_whole_number_of_megabytes_in_range(megabytes):
    _refused(
        RedshiftErrorCode.REDSHIFT_19,
        lambda: RedshiftDest(
            tables=["t"], dest_cfg={"redshift.staging_file_mb": megabytes}
        ),
    )


def test_an_unknown_dest_cfg_key_is_refused():
    with pytest.raises(ConnInitException):
        RedshiftDest(tables=["t"], dest_cfg={"redshift.other": 1})


# --- MergeCfg ----------------------------------------------------------


def test_merge_columns_are_folded_to_lower_case():
    cfg = MergeCfg(on=["Order_ID", '"Customer Id"'], op_column="OP")
    assert cfg._keys() == ["order_id", "customer id"]
    assert cfg._op_column() == "op"


def test_the_marker_is_not_a_key():
    with pytest.raises(SqlCommonValidateException):
        MergeCfg(on=["op"], op_column='"op"')
    with pytest.raises(SqlCommonValidateException):
        MergeCfg(on=["op"], op_column="OP")
