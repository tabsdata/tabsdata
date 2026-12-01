#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import logging

import polars as pl
import pytest

from tabsdatak.conn.redshift import MergeCfg, RedshiftDest

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _impl

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._plugin import (
    REDSHIFT_DEST,
    _is_connection_error,
    _RedshiftDestPlugin,
    _resolve_dest_cfg,
)
from tabsdatak.conn.redshift.error import (
    RedshiftErrorCode,
    RedshiftRuntimeException,
)
from test_tabsdatak.conn.redshift.support import conn, ctx

pytestmark = pytest.mark.redshift


def _frame() -> pl.LazyFrame:
    return pl.LazyFrame({"id": [1]})


def _written(monkeypatch, dest: RedshiftDest, tables) -> dict:
    captured: dict = {}

    def capture(cfg, frames):
        captured["cfg"], captured["frames"] = cfg, frames

    monkeypatch.setattr(_impl, "write_all_tables", capture)
    _RedshiftDestPlugin().write_out(ctx(), conn(), dest, tables)
    return captured


def test_the_definition_names_the_connector():
    assert REDSHIFT_DEST.type_ == "redshift-bulk-out"
    assert REDSHIFT_DEST.cardinality(RedshiftDest(tables=["a", "b"])) == 2


def test_the_dest_cfg_defaults():
    cfg = _resolve_dest_cfg(None)
    assert (cfg.logging_level, cfg.staging_file_mb) == (logging.ERROR, 100)


def test_the_write_carries_what_the_destination_says(monkeypatch):
    dest = RedshiftDest(
        tables=["a", "b"],
        if_table_exists="merge",
        merge_cfg=[
            MergeCfg(on=["x"], op_column="op"),
            MergeCfg(on=["y"], op_column="op"),
        ],
        schema_evolution="update",
        watermark_column="WM",
        transactional=False,
        dest_cfg={
            "redshift.staging_file_mb": 8,
            "redshift.case_sensitive_identifiers": True,
            "redshift.merge_mode": "sql",
        },
    )
    cfg = _written(monkeypatch, dest, [_frame(), _frame()])["cfg"]
    assert cfg.target_tables == ["a", "b"]
    assert (cfg.if_table_exists, cfg.schema_evolution) == ("merge", "update")
    assert (cfg.transactional, cfg.staging_file_mb) == (False, 8)
    assert cfg.merge_mode == "sql"
    assert cfg.case_sensitive is True
    assert cfg.watermark_column == "wm"  # unquoted, so lower-cased either way
    assert [merge._keys() for merge in cfg.merge_cfgs] == [["x"], ["y"]]


def test_a_slot_returned_as_none_leaves_its_table_and_its_merge_cfg_out(monkeypatch):
    dest = RedshiftDest(
        tables=["a", "b"],
        if_table_exists="merge",
        merge_cfg=[
            MergeCfg(on=["x"], op_column="op"),
            MergeCfg(on=["y"], op_column="op"),
        ],
    )
    captured = _written(monkeypatch, dest, [None, _frame()])
    assert captured["cfg"].target_tables == ["b"]
    assert [merge._keys() for merge in captured["cfg"].merge_cfgs] == [["y"]]
    assert len(captured["frames"]) == 1


def test_nothing_is_written_when_every_slot_is_none(monkeypatch):
    assert _written(monkeypatch, RedshiftDest(tables=["a"]), [None]) == {}


def test_a_slot_count_that_differs_from_the_tables_is_refused():
    with pytest.raises(RedshiftRuntimeException) as raised:
        _RedshiftDestPlugin().write_out(
            ctx(), conn(), RedshiftDest(tables=["a"]), [_frame(), _frame()]
        )
    assert raised.value.api_error is RedshiftErrorCode.REDSHIFT_4


class InterfaceError(Exception):
    pass


class ProgrammingError(Exception):
    pass


@pytest.mark.parametrize(
    "error,code",
    [
        (InterfaceError("gone"), RedshiftErrorCode.REDSHIFT_5),
        (ProgrammingError("refused"), RedshiftErrorCode.REDSHIFT_6),
        (ValueError("other"), RedshiftErrorCode.REDSHIFT_6),
    ],
)
def test_a_failure_is_reported_as_a_lost_connection_or_a_failed_write(
    monkeypatch, error, code
):
    def fail(cfg, frames):
        raise error

    monkeypatch.setattr(_impl, "write_all_tables", fail)
    with pytest.raises(RedshiftRuntimeException) as raised:
        _RedshiftDestPlugin().write_out(
            ctx(), conn(), RedshiftDest(tables=["a"]), [_frame()]
        )
    assert raised.value.api_error is code
    assert raised.value.__cause__ is error


def test_a_connector_failure_is_passed_through(monkeypatch):
    failure = RedshiftErrorCode.REDSHIFT_20.exception(bucket="b", actual="x", region="y")

    def fail(cfg, frames):
        raise failure

    monkeypatch.setattr(_impl, "write_all_tables", fail)
    with pytest.raises(RedshiftRuntimeException) as raised:
        _RedshiftDestPlugin().write_out(
            ctx(), conn(), RedshiftDest(tables=["a"]), [_frame()]
        )
    assert raised.value is failure


def test_only_a_lost_connection_is_a_connection_error():
    assert _is_connection_error(InterfaceError())
    assert not _is_connection_error(ProgrammingError())
