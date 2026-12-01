#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import io
import json

import polars as pl
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _staging, _types
from tabsdatak.conn.redshift.error import (
    RedshiftErrorCode,
    RedshiftRuntimeException,
)
from test_tabsdatak.conn.redshift.support import BUCKET, FakeS3, staging

pytestmark = pytest.mark.redshift

_PREFIX = "stage/fn1/"


def _frame(rows: int) -> pl.LazyFrame:
    return pl.LazyFrame({"id": range(rows), "name": ["abcdefgh"] * rows})


# --- parquet_parts -----------------------------------------------------


def _sizes(frame: pl.LazyFrame, part_bytes: int) -> list[tuple[int, int]]:
    parts = _staging.parquet_parts(frame, _types.arrow_schema(frame), part_bytes)
    return [(part.data.tell(), part.footer.num_rows) for part in parts]


@pytest.mark.parametrize("part_bytes", [100_000, 200_000, 1_000_000])
def test_every_file_is_under_the_size_asked(part_bytes):
    sizes = _sizes(_frame(600_000), part_bytes)
    assert len(sizes) > 1
    assert sum(rows for _, rows in sizes) == 600_000
    assert all(size <= part_bytes for size, _ in sizes)
    # And not far under it: the room left is a fifth of a batch at most.
    assert all(size >= part_bytes * 0.7 for size, _ in sizes[:-1])


def test_a_batch_is_cut_where_the_file_fills():
    sizes = _sizes(_frame(300_000), 200_000)
    assert any(rows % _staging.BATCH_ROWS for _, rows in sizes[:-1])


def test_rows_of_uneven_cost_still_land_under_the_size():
    rows = 400_000
    frame = pl.LazyFrame({
        "id": range(rows),
        "text": [("x" * (index % 97)) + str(index) for index in range(rows)],
    })
    sizes = _sizes(frame, 500_000)
    assert len(sizes) > 2
    assert all(size <= 500_000 for size, _ in sizes)


def test_a_size_smaller_than_a_row_still_writes_every_row():
    sizes = _sizes(_frame(5), 1)
    assert sum(rows for _, rows in sizes) == 5


def test_a_small_frame_is_one_file():
    frame = _frame(10)
    (part,) = _staging.parquet_parts(frame, _types.arrow_schema(frame), 1024 * 1024)
    table = pq.read_table(io.BytesIO(part.data.getvalue()))
    assert table.num_rows == 10
    assert part.lengths == {"name": 8}


def test_a_frame_with_no_rows_is_no_file():
    frame = _frame(0)
    assert list(_staging.parquet_parts(frame, _types.arrow_schema(frame), 1)) == []


def test_the_longest_value_is_measured_in_bytes():
    frame = pl.LazyFrame({"text": ["a", "ñandú", None], "raw": [b"abc", None, b""]})
    (part,) = _staging.parquet_parts(frame, _types.arrow_schema(frame), 1024)
    assert part.lengths == {"text": 7, "raw": 3}


# --- S3Staging ---------------------------------------------------------


def test_a_batch_is_staged_in_the_function_folder_behind_a_manifest(monkeypatch):
    client = FakeS3()
    staged = staging(client, monkeypatch, part_bytes=200_000).stage(
        "trx1_0", "t", _frame(300_000)
    )
    parts = sorted(key for key in client.objects if key.endswith(".parquet"))
    assert len(parts) > 1
    assert all(len(client.objects[key]) <= 200_000 for key in parts)
    assert parts[0] == f"{_PREFIX}trx1_0_00000.parquet"
    assert staged.manifest == f"s3://{BUCKET}/{_PREFIX}trx1_0.manifest"
    manifest = json.loads(client.objects[f"{_PREFIX}trx1_0.manifest"])
    assert manifest == {
        "entries": [
            {
                "url": f"s3://{BUCKET}/{key}",
                "mandatory": True,
                "meta": {"content_length": len(client.objects[key])},
            }
            for key in parts
        ]
    }
    assert staged.batch.rows == 300_000
    assert staged.batch.lengths == {"name": 8}
    assert len(staged.batch.footers) == len(parts)


def test_a_batch_with_no_rows_stages_nothing(monkeypatch):
    client = FakeS3()
    staged = staging(client, monkeypatch).stage("trx1_0", "t", _frame(0))
    assert staged.manifest is None
    assert staged.batch.rows == 0
    assert staged.schema.names == ["id", "name"]
    assert client.objects == {}


def test_a_storage_failure_names_the_table_and_the_folder(monkeypatch):
    client = FakeS3()
    client.fail_upload = ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
    with pytest.raises(RedshiftRuntimeException) as raised:
        staging(client, monkeypatch).stage("trx1_0", "t", _frame(10))
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_22


def test_a_failure_computing_the_frame_is_not_a_storage_failure(monkeypatch):
    frame = pl.LazyFrame({"a": ["x"]}).select(pl.col("a").cast(pl.Int64))
    with pytest.raises(Exception) as raised:
        staging(FakeS3(), monkeypatch).stage("trx1_0", "t", frame)
    assert not isinstance(raised.value, RedshiftRuntimeException)


def test_clearing_empties_the_function_folder_only(monkeypatch):
    client = FakeS3()
    client.objects = {
        f"{_PREFIX}old_0_00000.parquet": b"1",
        f"{_PREFIX}old_0.manifest": b"2",
        "stage/fn10/other.parquet": b"3",
        "stage/other.parquet": b"4",
    }
    staging(client, monkeypatch).clear()
    assert sorted(client.objects) == ["stage/fn10/other.parquet", "stage/other.parquet"]


def test_clearing_deletes_a_thousand_keys_a_request(monkeypatch):
    client = FakeS3()
    client.objects = {f"{_PREFIX}{index:05d}.parquet": b"" for index in range(2500)}
    staging(client, monkeypatch).clear()
    assert [len(keys) for keys in client.deleted] == [1000, 1000, 500]
    assert client.objects == {}


def test_a_failure_to_clear_does_not_fail_the_write(monkeypatch):
    client = FakeS3()
    monkeypatch.setattr(
        client, "get_paginator", lambda name: (_ for _ in ()).throw(RuntimeError())
    )
    staging(client, monkeypatch).clear()


# --- Region ------------------------------------------------------------


def test_a_bucket_in_the_region_is_accepted(monkeypatch):
    staging(FakeS3(), monkeypatch).check_region()


def test_a_bucket_in_another_region_is_refused(monkeypatch):
    with pytest.raises(RedshiftRuntimeException) as raised:
        staging(FakeS3(region="eu-west-1"), monkeypatch).check_region()
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_20


def test_a_refused_request_still_names_the_region(monkeypatch):
    client = FakeS3()

    def head_bucket(Bucket):
        raise ClientError(
            {
                "Error": {"Code": "301"},
                "ResponseMetadata": {
                    "HTTPHeaders": {"x-amz-bucket-region": "eu-west-1"}
                },
            },
            "HeadBucket",
        )

    monkeypatch.setattr(client, "head_bucket", head_bucket)
    with pytest.raises(RedshiftRuntimeException) as raised:
        staging(client, monkeypatch).check_region()
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_20


def test_a_request_refused_for_another_reason_is_left_to_the_staging(monkeypatch):
    client = FakeS3()

    def head_bucket(Bucket):
        raise ClientError({"Error": {"Code": "403"}}, "HeadBucket")

    monkeypatch.setattr(client, "head_bucket", head_bucket)
    staging(client, monkeypatch).check_region()


@pytest.mark.parametrize(
    "host,region",
    [
        ("wh.abc123.us-east-1.redshift.amazonaws.com", "us-east-1"),
        ("wg.123456789012.eu-west-1.redshift-serverless.amazonaws.com", "eu-west-1"),
        ("wh.abc.cn-north-1.redshift.amazonaws.com.cn", "cn-north-1"),
        ("warehouse.example.com", None),
        ("10.0.0.7", None),
    ],
)
def test_the_region_is_read_off_a_redshift_endpoint(host, region):
    assert _staging.endpoint_region(host) == region


def test_an_endpoint_in_another_region_is_refused():
    with pytest.raises(RedshiftRuntimeException) as raised:
        _staging.check_endpoint_region(
            "wh.abc123.us-east-1.redshift.amazonaws.com", "eu-west-1"
        )
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_21


def test_an_endpoint_with_no_region_in_its_name_is_accepted():
    _staging.check_endpoint_region("warehouse.example.com", "eu-west-1")
