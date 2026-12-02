#
# Copyright 2026 Tabsdata Inc.
#

"""Redshift adapter: what ``_plugin.py`` drives a write through.

A write stages each table's batch in S3 as parquet files behind a manifest
and has Redshift ``COPY`` them, all on one session. The driver imports
happen inside the functions, so importing ``tabsdatak.conn.redshift`` stays
cheap when nothing runs the plugin.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._merge._driver import merge_batch

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._watermark import watermarked_batch
from tabsdatak.conn.common.types import _convert

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import MergeCfg, RedshiftDestConn, _cfg, _types

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._merge import RedshiftMergeDialect

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._session import RedshiftSession

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._staging import (
    S3Staging,
    StagedBatch,
    check_endpoint_region,
)

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._warehouse import RedshiftWarehouse
from tabsdatak.conn.redshift.error import RedshiftErrorCode
from tabsdatak.spi import DestContext

if TYPE_CHECKING:
    import polars as pl

logger = logging.getLogger(__name__)

MEGABYTE = 1024 * 1024
IS_SERVERLESS = "is_serverless"
SERVERLESS_DOMAIN = ".redshift-serverless.amazonaws.com"


@dataclass(kw_only=True)
class RedshiftWriteCfg:
    conn: RedshiftDestConn
    target_tables: list[str]
    if_table_exists: str  # "append" | "replace" | "merge"
    schema_evolution: str  # "strict" | "update"
    transactional: bool
    merge_mode: str  # "redshift" | "sql"
    case_sensitive: bool
    staging_file_mb: int
    ctx: DestContext
    # Already in the form Redshift stores it under; ``None`` when the write
    # names no watermark.
    watermark_column: str | None = None
    # One entry per target table when merging; ``None`` otherwise.
    merge_cfgs: list[MergeCfg] | None = None


# --- Conn helpers ---------------------------------------------------


def is_serverless(conn: RedshiftDestConn) -> bool:
    """Whether ``conn`` is to a serverless workgroup: its host says so, or
    its ``conn_cfg`` does for a host that cannot."""
    forwarded = _cfg.forwarded(conn.conn_cfg, _cfg.REDSHIFT_CONNECTOR_PREFIX)
    return bool(forwarded.get(IS_SERVERLESS)) or conn._host().lower().endswith(
        SERVERLESS_DOMAIN
    )


def connection_parameters(conn: RedshiftDestConn) -> dict[str, Any]:
    """The keywords of ``redshift_connector.connect`` for ``conn``: what its
    ``conn_cfg`` forwards, then the connection's own fields.

    The login is always through IAM. A provisioned cluster is named with
    its identifier and the database user to become; a serverless workgroup
    takes neither, and is not given them.
    """
    parameters = _cfg.forwarded(conn.conn_cfg, _cfg.REDSHIFT_CONNECTOR_PREFIX)
    parameters.update(
        host=conn._host(),
        port=conn._port(),
        database=conn._database(),
        # Without ``iam`` the driver ignores the access key and attempts a
        # password login it has no password for.
        iam=True,
        access_key_id=_convert(conn.credentials.access_key_id, str),
        secret_access_key=_convert(conn.credentials.secret_access_key, str),
        region=conn.staging._region(),
        # With its statement cache, the driver renames statements from 1
        # again after each DDL in a session, and a statement it then sends
        # can bind to another one of the same name and hang; a write's
        # session is short, so it runs uncached.
        max_prepared_statements=0,
    )
    provisioned = {
        "cluster_identifier": conn._cluster_identifier(),
        "db_user": conn._db_user(),
    }
    if is_serverless(conn):
        unused = [name for name, value in provisioned.items() if value is not None]
        if unused:
            logger.warning(
                "redshift: %s is a serverless workgroup; RedshiftDestConn.%s"
                " apply only to a provisioned cluster and are not used",
                conn._host(),
                ", ".join(unused),
            )
        return parameters
    missing = [name for name, value in provisioned.items() if value is None]
    if missing:
        raise RedshiftErrorCode.REDSHIFT_11.exception(
            fields=", ".join(missing), host=conn._host()
        )
    parameters.update(provisioned)
    return parameters


def build_staging(conn: RedshiftDestConn, folder: str, file_mb: int) -> S3Staging:
    staging = conn.staging
    credentials = conn.credentials
    return S3Staging(
        bucket=staging._bucket(),
        region=staging._region(),
        base_path=staging._base_path(),
        folder=folder,
        access_key_id=_convert(credentials.access_key_id, str),
        secret_access_key=_convert(credentials.secret_access_key, str),
        part_bytes=file_mb * MEGABYTE,
        client_kwargs=_cfg.forwarded(conn.conn_cfg, _cfg.BOTO3_PREFIX),
        config_kwargs=_cfg.forwarded(conn.conn_cfg, _cfg.BOTOCORE_PREFIX),
    )


# --- Dest: write impl -----------------------------------------------


def write_all_tables(cfg: RedshiftWriteCfg, tables: list[pl.LazyFrame]) -> None:
    """Write ``tables[i]`` into ``cfg.target_tables[i]``, on one session and,
    when the write is transactional, in one transaction.

    The subscriber's staging folder, ``<function id>/``, is emptied before
    anything is staged, of whatever a failed earlier run left there, and
    again however the write ends.
    """
    conn = cfg.conn
    staging = build_staging(conn, cfg.ctx.function_id, cfg.staging_file_mb)
    check_endpoint_region(conn._host(), staging.region)
    staging.check_region()
    logger.debug("redshift: connecting to %r", conn._host())
    session = RedshiftSession(
        connection_parameters(conn), transactional=cfg.transactional
    )
    try:
        session.keep_case(cfg.case_sensitive)
        warehouse = RedshiftWarehouse(
            session,
            conn._schema(cfg.case_sensitive),
            conn._copy_role(),
            cfg.case_sensitive,
        )
        staging.clear()
        if cfg.schema_evolution == "update":
            _lengthen(cfg, warehouse, tables)
        try:
            if cfg.if_table_exists == "merge":
                _merge(cfg, warehouse, staging, tables)
            else:
                _load(cfg, warehouse, staging, tables)
            session.commit()
        except BaseException:
            session.rollback()
            raise
    finally:
        staging.clear()
        session.close()


def _name(cfg: RedshiftWriteCfg, position: int) -> str:
    return f"{cfg.ctx.transaction_id}_{position}"


def _lengthen(
    cfg: RedshiftWriteCfg,
    warehouse: RedshiftWarehouse,
    tables: list[pl.LazyFrame],
) -> None:
    """Lengthen the ``VARCHAR`` columns the batches have outgrown, ahead of
    the write's transaction: Redshift alters a column's type only outside
    one. They stay lengthened if the write then fails."""
    markers: list[str | None] = [
        merge_cfg._op_column(cfg.case_sensitive) for merge_cfg in cfg.merge_cfgs or []
    ] or [None] * len(tables)
    with warehouse.session.autocommitting():
        for table, frame, marker in zip(
            cfg.target_tables, tables, markers, strict=True
        ):
            if not warehouse.table_exists(table):
                continue
            lengthened = warehouse.lengthen(table, _types.adapted(frame), marker)
            if lengthened:
                logger.info("redshift: lengthened columns %s of %s", lengthened, table)


def _load(
    cfg: RedshiftWriteCfg,
    warehouse: RedshiftWarehouse,
    staging: S3Staging,
    tables: list[pl.LazyFrame],
) -> None:
    """Append to, or replace, every table. Every batch is staged before any
    table is touched, so the tables are locked only while they are loaded."""
    # Append is the only one of the two that stamps: a replace is refused the
    # column by RedshiftDest.validate.
    watermark = cfg.watermark_column if cfg.if_table_exists == "append" else None
    transaction_id = cfg.ctx.transaction_id
    staged: list[tuple[str, StagedBatch]] = []
    for position, (table, frame) in enumerate(
        zip(cfg.target_tables, tables, strict=True)
    ):
        if watermark is not None and warehouse.is_stamped(
            table, watermark, transaction_id
        ):
            logger.info(
                "Skipping append onto %s: watermark column %s already has value %s",
                table,
                watermark,
                transaction_id,
            )
            continue
        batch = watermarked_batch(frame, watermark, transaction_id, _types.adapted)
        staged.append((table, staging.stage(_name(cfg, position), table, batch)))

    for table, batch in staged:
        columns = _types.batch_columns(batch.schema, table, warehouse.fold)
        if warehouse.table_exists(table):
            if watermark is not None:
                # Strict adds nothing, and this is the one column it cannot
                # hold back: without it no row is ever stamped.
                warehouse.ensure_watermark_column(table, watermark)
            evolved = warehouse.evolve(
                table, columns, batch.batch, cfg.schema_evolution
            )
            if evolved:
                logger.info("redshift: evolved columns %s of %s", evolved, table)
            if cfg.if_table_exists == "replace":
                warehouse.empty(table)
        else:
            logger.info("redshift: creating table %s", table)
            warehouse.create_table(table, columns)
        if batch.manifest is not None:
            nested = any(_types.is_nested(entry.type) for entry in batch.schema)
            warehouse.load(table, columns, batch.manifest, nested)
        logger.info("redshift: wrote %d row(s) to %s", batch.batch.rows, table)


def _merge(
    cfg: RedshiftWriteCfg,
    warehouse: RedshiftWarehouse,
    staging: S3Staging,
    tables: list[pl.LazyFrame],
) -> None:
    """Merge every table through the shared driver, which owns the whole
    sequence; :class:`RedshiftMergeDialect` is what Redshift adds to it."""
    assert cfg.merge_cfgs is not None
    for position, (table, frame, merge_cfg) in enumerate(
        zip(cfg.target_tables, tables, cfg.merge_cfgs, strict=True)
    ):
        result = merge_batch(
            RedshiftMergeDialect(
                warehouse, staging, _name(cfg, position), cfg.merge_mode
            ),
            target=warehouse.fqn(table),
            batch=frame,
            cfg=merge_cfg._sql_merge_cfg(cfg.case_sensitive),
            schema_evolution=cfg.schema_evolution,
            ctx=cfg.ctx,
            watermark_column=cfg.watermark_column,
        )
        logger.info(
            "redshift: %s %s on columns %s",
            "replaced the rows of" if result.replaced else "merged into",
            table,
            result.written,
        )
