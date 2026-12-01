#
# Copyright 2026 Tabsdata Inc.
#

"""The destination-plugin cases, written once and run against a provisioned
cluster and a serverless workgroup by ``test_plugin_dest_provisioned.py`` and
``test_plugin_dest_serverless.py``.

Each case takes the domain and a scratch directory, drives the plugin with a
fabricated context, reads back through :class:`RedshiftStore`, and drops what it
created however it ends.
"""

from __future__ import annotations

import datetime as dt
import uuid
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Iterator

import polars as pl
import pytest
from tabsdatax.itest.fixture.functions.files import PluginDestCtx
from tabsdatax.itest.fixture.functions.harness import assert_frames_match
from testi_tabsdatak.conn.redshift.backend import RedshiftDomain, dest_conn, store

from tabsdatak.conn.common.sql.error import (
    SqlCommonErrorCode,
    SqlCommonRuntimeException,
)
from tabsdatak.conn.redshift import MergeCfg, RedshiftDest, _plugin as plugin

ROWS = pl.DataFrame({"id": [1, 2, 3], "name": ["alice", "bob", "carol"]})


class Ctx(PluginDestCtx):
    """A context whose function and transaction are the test's own, so two tests
    never share a staging folder, and a watermark tells their runs apart."""

    def __init__(self, work: Path, transaction_id: str | None = None) -> None:
        super().__init__(work)
        self._function_id = f"td-it-{uuid.uuid4().hex[:12]}"
        self._transaction_id = transaction_id or uuid.uuid4().hex

    @property
    def function_id(self) -> str:
        return self._function_id

    @property
    def transaction_id(self) -> str:
        return self._transaction_id


def _table(prefix: str) -> str:
    return f"td_it_{prefix}_{uuid.uuid4().hex[:8]}"


@contextmanager
def _tables(domain: RedshiftDomain, *prefixes: str) -> Iterator[list[str]]:
    names = [_table(prefix) for prefix in prefixes]
    db = store(domain)
    try:
        yield names
    finally:
        for name in names:
            db.drop_table(name)


def _write(
    domain: RedshiftDomain,
    work: Path,
    dest: RedshiftDest,
    frames: list[pl.DataFrame | None],
    ctx: Ctx | None = None,
    **conn: object,
) -> Ctx:
    ctx = ctx or Ctx(work)
    plugin._RedshiftDestPlugin().write_out(
        ctx,
        dest_conn(domain, **conn),
        dest,
        [None if frame is None else frame.lazy() for frame in frames],
    )
    return ctx


def append_creates_then_appends(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "append") as (table,):
        ctx = _write(domain, work, RedshiftDest(tables=[table]), [ROWS])
        assert_frames_match(db.read_table(table), ROWS)
        _write(domain, work, RedshiftDest(tables=[table]), [ROWS])
        assert db.count(table) == 2 * ROWS.height
        assert db.staged_keys(ctx.function_id) == []


def the_default_role_loads_the_staged_files(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "default_role") as (table,):
        ctx = _write(
            domain, work, RedshiftDest(tables=[table]), [ROWS], copy_role="default"
        )
        assert_frames_match(db.read_table(table), ROWS)
        assert db.staged_keys(ctx.function_id) == []


def replace_keeps_the_table(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "replace") as (table,):
        db.execute(
            f'CREATE TABLE "{domain.schema}"."{table}" (id BIGINT, name VARCHAR(16))'
        )
        db.execute(f'INSERT INTO "{domain.schema}"."{table}" VALUES (9, \'old\')')
        for transactional in (True, False):
            _write(
                domain,
                work,
                RedshiftDest(
                    tables=[table],
                    if_table_exists="replace",
                    transactional=transactional,
                ),
                [ROWS],
            )
            assert_frames_match(db.read_table(table), ROWS)
        # The table was emptied and refilled, never recreated: its own
        # definition, the shorter VARCHAR, is still there.
        assert db.column_types(table)["name"] == "character varying(16)"


def replace_with_no_rows_empties_the_table(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "empty") as (table,):
        _write(domain, work, RedshiftDest(tables=[table]), [ROWS])
        _write(
            domain,
            work,
            RedshiftDest(tables=[table], if_table_exists="replace"),
            [ROWS.head(0)],
        )
        assert db.count(table) == 0


def strict_refuses_a_new_column(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "strict") as (table,):
        _write(domain, work, RedshiftDest(tables=[table]), [ROWS])
        wider = ROWS.with_columns(pl.lit(1.5).alias("score"))
        with pytest.raises(SqlCommonRuntimeException) as raised:
            _write(domain, work, RedshiftDest(tables=[table]), [wider])
        assert raised.value.api_error is SqlCommonErrorCode.SQL_COMMON_10
        assert db.count(table) == ROWS.height


def update_adds_a_column_and_lengthens_a_varchar(
    domain: RedshiftDomain, work: Path
) -> None:
    db = store(domain)
    with _tables(domain, "update") as (table,):
        db.execute(
            f'CREATE TABLE "{domain.schema}"."{table}" (id BIGINT, name VARCHAR(4))'
        )
        batch = ROWS.with_columns(pl.lit(1.5).alias("score"))
        _write(
            domain,
            work,
            RedshiftDest(tables=[table], schema_evolution="update"),
            [batch],
        )
        types = db.column_types(table)
        assert types["name"] == "character varying(65535)"
        assert types["score"] == "double precision"
        assert_frames_match(db.read_table(table), batch)


def wider_numbers_that_fit_load_into_the_column(
    domain: RedshiftDomain, work: Path
) -> None:
    db = store(domain)
    with _tables(domain, "fits") as (table,):
        db.execute(
            f'CREATE TABLE "{domain.schema}"."{table}" (id INTEGER, name VARCHAR(8))'
        )
        _write(domain, work, RedshiftDest(tables=[table]), [ROWS])
        assert db.column_types(table)["id"] == "integer"
        assert_frames_match(db.read_table(table), ROWS)


def an_existing_table_of_another_layout_is_loaded_by_name(
    domain: RedshiftDomain, work: Path
) -> None:
    db = store(domain)
    with _tables(domain, "layout") as (table,):
        db.execute(
            f'CREATE TABLE "{domain.schema}"."{table}"'
            " (extra DATE, name VARCHAR(16), id BIGINT)"
        )
        _write(domain, work, RedshiftDest(tables=[table]), [ROWS])
        got = db.read_table(table)
        assert_frames_match(got, ROWS)
        assert got["extra"].null_count() == ROWS.height


def types_land_in_their_redshift_types(domain: RedshiftDomain, work: Path) -> None:
    frame = pl.DataFrame({
        "i8": pl.Series([-1], dtype=pl.Int8),
        "i32": pl.Series([7], dtype=pl.Int32),
        "u64": pl.Series([2**63], dtype=pl.UInt64),
        "f32": pl.Series([1.5], dtype=pl.Float32),
        "f64": [2.25],
        "dec": pl.Series([Decimal("12.34")], dtype=pl.Decimal(10, 2)),
        "flag": [True],
        "text": ["ñandú"],
        "day": [dt.date(2026, 1, 2)],
        "ts": [dt.datetime(2026, 1, 2, 3, 4, 5, 123456)],
        "tz": pl.Series(
            [dt.datetime(2026, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)],
            dtype=pl.Datetime("us", "UTC"),
        ),
        "tod": [dt.time(9, 30, 15)],
        "span": [dt.timedelta(seconds=2)],
        "raw": [b"\x00\x01"],
        "items": [[1, 2]],
        "record": [{"a": 1}],
    })
    db = store(domain)
    with _tables(domain, "types") as (table,):
        _write(domain, work, RedshiftDest(tables=[table]), [frame])
        types = db.column_types(table)
        assert types == {
            "i8": "smallint",
            "i32": "integer",
            "u64": "numeric(20,0)",
            "f32": "real",
            "f64": "double precision",
            "dec": "numeric(10,2)",
            "flag": "boolean",
            "text": "character varying(65535)",
            "day": "date",
            "ts": "timestamp without time zone",
            "tz": "timestamp with time zone",
            "tod": "timestamp without time zone",
            "span": "bigint",
            "raw": "binary varying",
            "items": "super",
            "record": "super",
        }
        row = db.read_table(table).row(0, named=True)
        assert row["i8"] == -1 and row["u64"] == Decimal(2**63)
        assert row["dec"] == Decimal("12.34") and row["text"] == "ñandú"
        assert row["ts"] == dt.datetime(2026, 1, 2, 3, 4, 5, 123456)
        assert row["tod"] == dt.datetime(1970, 1, 1, 9, 30, 15)
        assert row["span"] == 2_000_000
        # A second write finds every column as the first one left it.
        _write(domain, work, RedshiftDest(tables=[table]), [frame])
        assert db.count(table) == 2


def many_staged_files_load_as_one(domain: RedshiftDomain, work: Path) -> None:
    rows = 400_000
    frame = pl.DataFrame({
        "id": range(rows),
        "name": [f"name-{index:08d}" for index in range(rows)],
    })
    db = store(domain)
    with _tables(domain, "files") as (table,):
        _write(
            domain,
            work,
            RedshiftDest(tables=[table], dest_cfg={"redshift.staging_file_mb": 1}),
            [frame],
        )
        assert db.count(table) == rows


def _merge_dest(table: str, **kwargs: object) -> RedshiftDest:
    return RedshiftDest(
        tables=[table],
        if_table_exists="merge",
        merge_cfg=[MergeCfg(on=["id"], op_column="op")],
        **kwargs,
    )


def _changes(*records: tuple) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "id": [record[0] for record in records],
            "op": [record[1] for record in records],
            "name": [record[2] for record in records],
        },
        schema={"id": pl.Int64, "op": pl.String, "name": pl.String},
    )


def _names(domain: RedshiftDomain, table: str) -> dict[int, str]:
    got = store(domain).read_table(table)
    return dict(zip(got["id"].to_list(), got["name"].to_list()))


def merge_applies_inserts_updates_and_deletes(
    domain: RedshiftDomain, work: Path
) -> None:
    with _tables(domain, "merge") as (table,):
        _write(
            domain,
            work,
            _merge_dest(table),
            [_changes((1, "i", "a"), (2, "i", "b"), (3, "i", "c"))],
        )
        assert _names(domain, table) == {1: "a", 2: "b", 3: "c"}
        _write(
            domain,
            work,
            _merge_dest(table),
            [_changes((1, "u", "a2"), (2, "d", None), (4, "I", "d"), (4, "U", "d2"))],
        )
        assert _names(domain, table) == {1: "a2", 3: "c", 4: "d2"}
        # The marker never reaches the target.
        assert "op" not in store(domain).column_types(table)


def merge_mode_decides_a_marker_the_table_contradicts(
    domain: RedshiftDomain, work: Path, mode: str
) -> None:
    expected = {
        "redshift": {1: "inserted-again", 2: "updated-new"},
        "sql": {1: "a"},
    }[mode]
    with _tables(domain, f"mode_{mode}") as (table,):
        _write(domain, work, _merge_dest(table), [_changes((1, "i", "a"))])
        _write(
            domain,
            work,
            _merge_dest(table, dest_cfg={"redshift.merge_mode": mode}),
            [_changes((1, "i", "inserted-again"), (2, "u", "updated-new"))],
        )
        assert _names(domain, table) == expected


def merge_with_a_reset_replaces_the_rows(domain: RedshiftDomain, work: Path) -> None:
    with _tables(domain, "reset") as (table,):
        _write(
            domain, work, _merge_dest(table), [_changes((1, "i", "a"), (2, "i", "b"))]
        )
        _write(
            domain,
            work,
            _merge_dest(table),
            [_changes((1, "u", "void"), (None, "l", None), (5, "i", "e"))],
        )
        assert _names(domain, table) == {5: "e"}


def a_rerun_with_a_watermark_writes_nothing(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "watermark") as (table,):
        dest = RedshiftDest(tables=[table], watermark_column="td_trx")
        ctx = _write(domain, work, dest, [ROWS])
        _write(domain, work, dest, [ROWS], ctx=Ctx(work, ctx.transaction_id))
        got = db.read_table(table)
        assert got.height == ROWS.height
        assert set(got["td_trx"].to_list()) == {ctx.transaction_id}


def a_failed_table_rolls_back_every_table(domain: RedshiftDomain, work: Path) -> None:
    db = store(domain)
    with _tables(domain, "first", "second") as (first, second):
        _write(domain, work, RedshiftDest(tables=[first]), [ROWS])
        db.execute(f'CREATE TABLE "{domain.schema}"."{second}" (id BIGINT)')
        with pytest.raises(SqlCommonRuntimeException):
            _write(
                domain,
                work,
                RedshiftDest(tables=[first, second], if_table_exists="replace"),
                [ROWS.head(1), ROWS],
            )
        assert_frames_match(db.read_table(first), ROWS)


def a_session_that_keeps_case_keeps_quoted_names(
    domain: RedshiftDomain, work: Path
) -> None:
    db = store(domain, case_sensitive=True)
    table = f"TD_IT_Case_{uuid.uuid4().hex[:8]}"
    frame = pl.DataFrame({"Id": [1], "ID": [2]})
    try:
        _write(
            domain,
            work,
            RedshiftDest(
                tables=[f'"{table}"'],
                dest_cfg={"redshift.case_sensitive_identifiers": True},
            ),
            [frame],
        )
        assert db.table_exists(table)
        assert list(db.column_types(table)) == ["Id", "ID"]
    finally:
        db.execute(f'DROP TABLE IF EXISTS "{domain.schema}"."{table}"')
