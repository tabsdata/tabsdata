#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from datetime import datetime, timezone

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame, functions as td
from tabsdatak.tableframe._engine.constant.column.names import (
    TD_CREATED_SYSTEM_COLUMN_NAME as CREATED,
    TD_LOGICAL_SYSTEM_COLUMN_NAME as LOGICAL,
    TD_VERSION_SYSTEM_COLUMN_NAME as PHYSICAL,
)
from tabsdatak.tableframe._engine.model.frame import DataVersion
from tabsdatak.tableframe._engine.taxonomy.frame import CreationMode
from tabsdatak.tableframe.context import TableFrameContext

pytestmark = pytest.mark.tableframe

AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _version(name: str, created: str | None = None) -> DataVersion:
    return (
        DataVersion
        .builder()
        .with_execution(f"E{name}")
        .with_transaction(f"T{name}")
        .with_version(f"P{name}")
        .with_logical(f"L{name}")
        .with_created(created or f"L{name}")
        .with_timestamp(AT)
        .build()
    )


def _read(data: dict, idx: int, version: DataVersion) -> TableFrame:
    return TableFrame._build(
        pl.LazyFrame(data), CreationMode.MUT, idx=idx, version=version
    )


def _column(frame: TableFrame, name: str) -> list:
    return frame._lf.select(name).collect()[name].to_list()


def test_the_context_holds_the_version_read():
    frame = _read({"v": [1, 2]}, 0, _version("2", created="L1"))
    assert frame.context == TableFrameContext(
        version_execution="E2",
        version_transaction="T2",
        version_physical="P2",
        version_logical="L2",
        version_created="L1",
        version_timestamp=AT,
    )


def test_every_row_carries_the_version_read():
    frame = _read({"v": [1, 2]}, 0, _version("2", created="L1"))
    assert _column(frame, LOGICAL) == ["L2", "L2"]
    assert _column(frame, CREATED) == ["L1", "L1"]
    assert _column(frame, PHYSICAL) == ["P2", "P2"]


def test_a_version_that_repeats_an_earlier_one_is_told_apart():
    own = _read({"v": [1]}, 0, _version("1"))
    carried = _read({"v": [1]}, 1, _version("2", created="L1"))
    assert own.context.version_created == own.context.version_logical
    assert carried.context.version_created != carried.context.version_logical


def test_a_frame_not_read_from_a_table_has_an_empty_context():
    assert TableFrame.from_dict({"v": [1]}).context == TableFrameContext()
    assert TableFrame.empty().context == TableFrameContext()


def test_a_publisher_frame_knows_its_run_but_not_a_version():
    version = (
        DataVersion
        .builder()
        .with_execution("E")
        .with_transaction("T")
        .with_version(DataVersion.empty().version)
        .with_timestamp(AT)
        .build()
    )
    context = _read({"v": [1]}, 0, version).context
    assert (context.version_execution, context.version_transaction) == ("E", "T")
    assert context.version_physical is None
    assert context.version_logical is None


def test_a_version_without_logical_ids_leaves_them_unknown():
    version = (
        DataVersion
        .builder()
        .with_execution("E")
        .with_transaction("T")
        .with_version("P")
        .with_timestamp(AT)
        .build()
    )
    frame = _read({"v": [1]}, 0, version)
    assert frame.context.version_physical == "P"
    assert frame.context.version_logical is None
    assert frame.context.version_created is None


def test_an_operation_keeps_the_context():
    frame = _read({"v": [1, 2]}, 0, _version("2", created="L1"))
    changed = frame.filter(td.col("v") > 1).with_columns(w=td.col("v") * 2)
    assert changed.context == frame.context


def test_stacked_versions_keep_their_own_on_each_row():
    own = _read({"v": [1]}, 0, _version("1"))
    carried = _read({"v": [2]}, 1, _version("2", created="L1"))
    stacked = td.concat([own, carried])
    assert stacked.context == own.context
    kept = stacked.filter(td.col(CREATED) == td.col(LOGICAL))
    assert _column(kept, "v") == [1]


def test_a_group_takes_the_logical_ids_of_its_latest_version():
    own = _read({"k": [1], "v": [1]}, 0, _version("1"))
    carried = _read({"k": [1], "v": [2]}, 1, _version("2", created="L1"))
    grouped = td.concat([own, carried]).group_by("k").agg(td.col("v").sum())
    assert _column(grouped, LOGICAL) == ["L2"]
    assert _column(grouped, CREATED) == ["L1"]


def test_the_logical_ids_are_never_written():
    frame = _read({"v": [1]}, 0, _version("2", created="L1"))
    stored = frame._persisted().collect_schema().names()
    assert LOGICAL not in stored
    assert CREATED not in stored
