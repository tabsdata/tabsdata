#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import polars as pl

# noinspection PyProtectedMember
from tabsdatak.conn.common._dest import present
from tabsdatak.conn.common.error import ConnException
from tabsdatak.conn.redshift import (
    DestCfgKey,
    DestCfgSpec,
    RedshiftDest,
    RedshiftDestConn,
)

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._cfg import MERGE_MODE_DEFAULT, STAGING_FILE_MB_DEFAULT

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._explorer import RedshiftConnectionExplorer
from tabsdatak.conn.redshift.error import RedshiftErrorCode
from tabsdatak.spi import (
    DestContext,
    DestDef,
    DestPlugin,
)

logger = logging.getLogger(__name__)


# --- dest_cfg keys --------------------------------------------------
_KEY_DEST_LOGGING_LEVEL: DestCfgKey = "redshift.logging_level"
_KEY_DEST_STAGING_FILE_MB: DestCfgKey = "redshift.staging_file_mb"
_KEY_DEST_CASE_SENSITIVE: DestCfgKey = "redshift.case_sensitive_identifiers"
_KEY_DEST_MERGE_MODE: DestCfgKey = "redshift.merge_mode"

_DEST_CFGS_DEFAULTS: dict[DestCfgKey, Any] = {
    _KEY_DEST_LOGGING_LEVEL: logging.ERROR,
    _KEY_DEST_STAGING_FILE_MB: STAGING_FILE_MB_DEFAULT,
    _KEY_DEST_CASE_SENSITIVE: False,
    _KEY_DEST_MERGE_MODE: MERGE_MODE_DEFAULT,
}

# The loggers of the connector's own modules, and of the driver.
_LOGGERS = ("tabsdatak.conn.redshift", "redshift_connector")


@dataclass(frozen=True)
class _WriterCfg:
    logging_level: int
    staging_file_mb: int


def _resolve_dest_cfg(dest_cfg: DestCfgSpec | None) -> _WriterCfg:
    cfg = dest_cfg or {}
    for k in cfg:
        if k not in _DEST_CFGS_DEFAULTS:
            logger.warning(
                f"Unknown dest_cfg key {k!r}, ignoring (allowed: "
                f"{sorted(_DEST_CFGS_DEFAULTS)})"
            )

    def _get(key: DestCfgKey) -> Any:
        return cfg.get(key, _DEST_CFGS_DEFAULTS[key])

    return _WriterCfg(
        logging_level=int(_get(_KEY_DEST_LOGGING_LEVEL)),
        staging_file_mb=int(_get(_KEY_DEST_STAGING_FILE_MB)),
    )


def _is_connection_error(exc: BaseException) -> bool:
    """Whether a failure after connecting lost the connection.

    ``redshift_connector`` raises ``InterfaceError`` or ``OperationalError``
    when it cannot reach the server, and ``ProgrammingError`` for every
    statement the server refuses, which is a write failure. The class names
    are matched, rather than the classes imported, so the package stays cheap
    to import.
    """
    return any(
        cls.__name__ in {"InterfaceError", "OperationalError", "ConnectionError"}
        for cls in type(exc).__mro__
    )


class _RedshiftDestPlugin(
    DestPlugin[RedshiftDestConn, RedshiftDest, list[pl.LazyFrame | None]],
):
    def write_out(
        self,
        ctx: DestContext,
        conn: RedshiftDestConn,
        dest: RedshiftDest,
        tables: list[pl.LazyFrame | None],
    ) -> None:
        # noinspection PyProtectedMember
        from tabsdatak.conn.redshift import _impl

        cfg = _resolve_dest_cfg(dest.dest_cfg)
        for name in _LOGGERS:
            logging.getLogger(name).setLevel(cfg.logging_level)

        if len(dest.tables) != len(tables):
            raise RedshiftErrorCode.REDSHIFT_4.exception(
                tables=len(dest.tables),
                slots=len(tables),
            )

        logger.info("redshift: write_out starting (%d table(s))", len(dest.tables))
        merge_cfgs = dest._merge_cfgs()
        if merge_cfgs is None:
            frames, target_tables = present(tables, dest.tables)
        else:
            frames, target_tables, merge_cfgs = present(tables, dest.tables, merge_cfgs)
        if not frames:
            logger.info("redshift: no table to write, nothing to do")
            return

        write_cfg = _impl.RedshiftWriteCfg(
            conn=conn,
            target_tables=target_tables,
            if_table_exists=dest.if_table_exists,
            schema_evolution=dest._evolution().schema_evolution,
            transactional=dest.transactional,
            merge_mode=dest._merge_mode(),
            case_sensitive=dest._case_sensitive(),
            staging_file_mb=cfg.staging_file_mb,
            ctx=ctx,
            watermark_column=dest._watermark_column(),
            merge_cfgs=merge_cfgs,
        )
        try:
            _impl.write_all_tables(write_cfg, frames)
        except ConnException:
            raise
        except Exception as e:  # noqa: BLE001 -- runtime wrapper
            if _is_connection_error(e):
                raise RedshiftErrorCode.REDSHIFT_5.exception(
                    cause=e,
                    host=conn._host(),
                )
            raise RedshiftErrorCode.REDSHIFT_6.exception(
                cause=e,
                table=", ".join(write_cfg.target_tables),
            )
        logger.info("redshift: write_out finished (%d table(s))", len(frames))


REDSHIFT_DEST = DestDef(
    conn=RedshiftDestConn,
    type_="redshift-bulk-out",
    system="Redshift",
    dest_version="v1",
    dest=RedshiftDest,
    cardinality=lambda dest: len(dest.tables),
    plugin=_RedshiftDestPlugin,
    explorer=RedshiftConnectionExplorer,
    icon="conn/redshift/resources/redshift.svg",
)
