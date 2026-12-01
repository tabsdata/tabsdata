#
# Copyright 2026 Tabsdata Inc.
#

"""Staging a batch in S3 as parquet files behind a manifest, for a ``COPY``.

A subscriber stages in a folder of its own, ``<base_path>/<function id>/``,
which it empties before and after every load. Two runs of one function
never overlap, so emptying the folder touches no other load.
"""

from __future__ import annotations

import io
import json
import logging
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from tabsdatak.conn.common.types import cloud_full_path, normalize_dir_path

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._iceberg import Batch
from tabsdatak.conn.redshift.error import RedshiftErrorCode

if TYPE_CHECKING:
    import polars as pl
    import pyarrow as pa
    import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

BATCH_ROWS = 65_536
# The share of an average batch a file is left short of its size by.
ROOM = 0.2
PART_NAME = "{}_{:05d}.parquet"
MANIFEST_NAME = "{}.manifest"
# What one DeleteObjects request takes.
DELETE_KEYS = 1000
ENDPOINT_URL = "endpoint_url"

_ENDPOINT_REGION = re.compile(
    r"\.([a-z]{2}(?:-[a-z]+)+-\d+)\.redshift(?:-serverless)?\.amazonaws\.com(?:\.cn)?$"
)


def endpoint_region(host: str) -> str | None:
    """The region in the name of a Redshift endpoint, or ``None`` for a host
    that does not carry one: a custom domain name or a VPC endpoint."""
    match = _ENDPOINT_REGION.search(host.strip().lower())
    return match[1] if match else None


def check_endpoint_region(host: str, region: str) -> None:
    actual = endpoint_region(host)
    if actual is not None and actual != region:
        raise RedshiftErrorCode.REDSHIFT_21.exception(
            host=host, actual=actual, region=region
        )


@dataclass(frozen=True)
class Part:
    """One parquet file of a batch, written and not yet uploaded."""

    data: io.BytesIO
    footer: pq.FileMetaData
    lengths: dict[str, int]


def parquet_parts(
    frame: pl.LazyFrame, schema: pa.Schema, part_bytes: int
) -> Iterator[Part]:
    """``frame`` as parquet files of at most about ``part_bytes`` each, one at
    a time; none for a frame with no rows.

    The rows arrive in batches of :data:`BATCH_ROWS`. What a row costs in a
    file is measured, not guessed: the bytes the files written so far hold,
    over their rows. A batch that would take a file past its size is cut, the
    file getting only the rows that fit short of ``part_bytes`` by
    :data:`ROOM` of an average batch, so that rows costing more than the
    average still land under it. Until a batch is written there is nothing to
    measure, and a row is taken to cost what it does in memory, which is more
    than it will.
    """
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    sized = [
        entry.name for entry in schema if _is_text(entry.type) or _is_bytes(entry.type)
    ]
    data = io.BytesIO()
    footers: list[pq.FileMetaData] = []
    lengths: dict[str, int] = {}
    writer = None
    file_rows = 0
    written_bytes = 0
    written_rows = 0

    def close() -> Part:
        assert writer is not None
        writer.close()
        return Part(data, footers[0], lengths)

    for batch in frame.collect_batches(chunk_size=BATCH_ROWS):
        table = batch.to_arrow().cast(schema)
        offset = 0
        while offset < table.num_rows:
            pending = table.num_rows - offset
            row_bytes = (
                written_bytes / written_rows
                if written_rows
                else max(table.nbytes / table.num_rows, 1)
            )
            room = min(ROOM * row_bytes * BATCH_ROWS, ROOM * part_bytes)
            fitting = int((part_bytes - room - data.tell()) / row_bytes)
            if fitting <= 0 and file_rows:
                yield close()
                data, footers, lengths, writer = io.BytesIO(), [], {}, None
                file_rows = 0
                continue
            # A file takes a row whatever it costs: one that fits no file
            # still has to be written.
            rows = min(max(fitting, 1), pending)
            piece = table.slice(offset, rows)
            if writer is None:
                # 2.4 keeps nanoseconds, which Redshift does not read, out.
                writer = pq.ParquetWriter(
                    data, schema, version="2.4", metadata_collector=footers
                )
            before = data.tell()
            writer.write_table(piece)
            written_bytes += data.tell() - before
            written_rows += rows
            file_rows += rows
            offset += rows
            for name in sized:
                longest = pc.max(pc.binary_length(piece.column(name))).as_py()
                if longest is not None:
                    lengths[name] = max(lengths.get(name, 0), longest)
    if writer is not None:
        yield close()


def _is_text(arrow_type: pa.DataType) -> bool:
    import pyarrow as pa

    return pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type)


def _is_bytes(arrow_type: pa.DataType) -> bool:
    import pyarrow as pa

    return pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type)


@dataclass(frozen=True)
class StagedBatch:
    """A batch staged for a ``COPY``.

    Args:
        manifest: The ``s3://`` URL of the manifest listing its files, or
            ``None`` for a batch with no rows, which stages nothing.
        schema: The schema its files were written with.
        batch: What is known of its values.
    """

    manifest: str | None
    schema: pa.Schema
    batch: Batch


@dataclass(frozen=True)
class S3Staging:
    """The folder of one subscriber in the staging bucket.

    Args:
        bucket: The bucket.
        region: The region of the bucket, and of the Redshift warehouse.
        base_path: The key prefix every subscriber stages under.
        folder: The subscriber's own folder under ``base_path``.
        access_key_id: The access key the files are written and deleted with.
        secret_access_key: Its secret.
        part_bytes: The size a parquet file is closed at.
        client_kwargs: Further keywords of the S3 client.
        config_kwargs: The keywords of the client's ``botocore`` config.
    """

    bucket: str
    region: str
    base_path: str
    folder: str
    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)
    part_bytes: int
    client_kwargs: dict[str, Any] = field(default_factory=dict, repr=False)
    config_kwargs: dict[str, Any] = field(default_factory=dict, repr=False)

    def client(self) -> Any:
        import boto3
        from botocore.config import Config

        return boto3.client(
            "s3",
            region_name=self.region,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
            config=Config(**self.config_kwargs),
            **self.client_kwargs,
        )

    def key(self, name: str) -> str:
        return cloud_full_path(self.base_path, f"{self.folder}/{name}")

    def prefix(self) -> str:
        return normalize_dir_path(
            cloud_full_path(self.base_path, self.folder),
            lead_separator=False,
            back_separator=True,
        )

    def url(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"

    def check_region(self) -> None:
        """Refuse a bucket outside ``region``. Skipped for a custom endpoint,
        which is not AWS's to say the region of."""
        from botocore.exceptions import ClientError

        if ENDPOINT_URL in self.client_kwargs:
            return
        try:
            response = self.client().head_bucket(Bucket=self.bucket)
        except ClientError as error:
            # A refusal names the bucket's region too. One that is not about
            # the region is left for the staging itself to report.
            response = error.response
            logger.debug("Could not read the region of %s", self.bucket, exc_info=True)
        actual = _bucket_region(response)
        if actual is not None and actual != self.region:
            raise RedshiftErrorCode.REDSHIFT_20.exception(
                bucket=self.bucket, actual=actual, region=self.region
            )

    def stage(self, name: str, table: str, frame: pl.LazyFrame) -> StagedBatch:
        """Write ``frame`` as ``<name>_<part>.parquet`` files and a
        ``<name>.manifest`` listing them, for the load of ``table``."""
        # noinspection PyProtectedMember
        from tabsdatak.conn.redshift._types import arrow_schema

        schema = arrow_schema(frame)
        client = self.client()
        entries = []
        footers = []
        lengths: dict[str, int] = {}
        try:
            for index, part in enumerate(parquet_parts(frame, schema, self.part_bytes)):
                key = self.key(PART_NAME.format(name, index))
                size = part.data.tell()
                logger.debug("Staging %s (%d bytes)", self.url(key), size)
                part.data.seek(0)
                client.upload_fileobj(part.data, self.bucket, key)
                # A file missing from S3 fails the load only when mandatory,
                # and a parquet file is listed with its length.
                entries.append({
                    "url": self.url(key),
                    "mandatory": True,
                    "meta": {"content_length": size},
                })
                footers.append(part.footer)
                for column, longest in part.lengths.items():
                    lengths[column] = max(lengths.get(column, 0), longest)
            rows = sum(footer.num_rows for footer in footers)
            batch = Batch(rows=rows, footers=footers, lengths=lengths)
            if not entries:
                return StagedBatch(manifest=None, schema=schema, batch=batch)
            manifest = self.key(MANIFEST_NAME.format(name))
            client.put_object(
                Bucket=self.bucket,
                Key=manifest,
                Body=json.dumps({"entries": entries}).encode("utf-8"),
            )
        except Exception as error:
            if not _is_storage_error(error):
                raise
            raise RedshiftErrorCode.REDSHIFT_22.exception(
                cause=error, table=table, bucket=self.bucket, prefix=self.prefix()
            )
        logger.info(
            "Staged %d row(s) for %s in %d file(s) under %s",
            rows,
            table,
            len(entries),
            self.url(self.prefix()),
        )
        return StagedBatch(manifest=self.url(manifest), schema=schema, batch=batch)

    def clear(self) -> None:
        """Delete every object in the folder. A failure is only logged: the
        next run clears the folder again."""
        try:
            client = self.client()
            keys = [
                item["Key"]
                for page in client.get_paginator("list_objects_v2").paginate(
                    Bucket=self.bucket, Prefix=self.prefix()
                )
                for item in page.get("Contents", [])
            ]
            failed = 0
            for start in range(0, len(keys), DELETE_KEYS):
                response = client.delete_objects(
                    Bucket=self.bucket,
                    Delete={
                        "Objects": [
                            {"Key": key} for key in keys[start : start + DELETE_KEYS]
                        ],
                        "Quiet": True,
                    },
                )
                failed += len(response.get("Errors", []))
            if failed:
                logger.warning(
                    "Could not delete %d staged object(s) under %s (the next"
                    " run deletes them)",
                    failed,
                    self.url(self.prefix()),
                )
            logger.debug(
                "Deleted %d staged object(s) under %s",
                len(keys) - failed,
                self.url(self.prefix()),
            )
        except Exception:  # noqa: BLE001 -- cleanup never fails a write
            logger.warning(
                "Could not clear %s (the next run clears it)",
                self.url(self.prefix()),
                exc_info=True,
            )


def _bucket_region(response: dict[str, Any]) -> str | None:
    headers = response.get("ResponseMetadata", {}).get("HTTPHeaders", {})
    return response.get("BucketRegion") or headers.get("x-amz-bucket-region")


def _is_storage_error(error: BaseException) -> bool:
    from boto3.exceptions import Boto3Error
    from botocore.exceptions import BotoCoreError, ClientError

    return isinstance(error, (Boto3Error, BotoCoreError, ClientError))
