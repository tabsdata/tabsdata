#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import io

import polars as pl
import pyarrow.parquet as pq
import pytest

from tabsdatak.conn.common.sql.error import (
    SqlCommonErrorCode,
    SqlCommonRuntimeException,
)

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _iceberg, _types

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._iceberg import Batch

# noinspection PyProtectedMember
from tabsdatak.conn.redshift._warehouse import RedshiftWarehouse
from test_tabsdatak.conn.redshift.support import FakeSession

pytestmark = pytest.mark.redshift

_TABLE = ("public", "t")


def _batch(frame: pl.DataFrame) -> tuple[list[tuple[str, str]], Batch]:
    adapted = _types.adapted(frame.lazy())
    schema = _types.arrow_schema(adapted)
    data = io.BytesIO()
    adapted.collect().write_parquet(data)
    lengths = {
        name: max((len(str(value).encode()) for value in frame[name] if value), default=0)
        for name, dtype in frame.schema.items()
        if dtype == pl.String
    }
    batch = Batch(
        rows=frame.height,
        footers=[pq.read_metadata(io.BytesIO(data.getvalue()))],
        lengths=lengths,
    )
    return _types.batch_columns(schema, "t", str.lower), batch


def _evolve(stored, frame: pl.DataFrame, evolution: str):
    session = FakeSession({_TABLE: stored})
    warehouse = RedshiftWarehouse(session, "public", "default")
    columns, batch = _batch(frame)
    changed = warehouse.evolve("t", columns, batch, evolution)
    return changed, session


def _refused(stored, frame: pl.DataFrame, evolution: str) -> str:
    with pytest.raises(SqlCommonRuntimeException) as raised:
        _evolve(stored, frame, evolution)
    assert raised.value.api_error is SqlCommonErrorCode.SQL_COMMON_10
    return str(raised.value)


@pytest.mark.parametrize("evolution", ["strict", "update"])
def test_a_batch_matching_the_table_changes_nothing(evolution):
    changed, session = _evolve(
        [("id", "BIGINT"), ("name", "VARCHAR(65535)")],
        pl.DataFrame({"id": [1], "name": ["a"]}),
        evolution,
    )
    assert changed == [] and session.executed == []


@pytest.mark.parametrize("evolution", ["strict", "update"])
def test_a_column_the_batch_lacks_is_left_alone(evolution):
    changed, session = _evolve(
        [("id", "BIGINT"), ("gone", "DATE")], pl.DataFrame({"id": [1]}), evolution
    )
    assert changed == [] and session.executed == []


def test_update_adds_a_column_the_table_lacks():
    changed, session = _evolve(
        [("id", "BIGINT")], pl.DataFrame({"id": [1], "New Col": ["a"]}), "update"
    )
    assert changed == ["New Col"]
    assert session.executed == [
        'ALTER TABLE "public"."t" ADD COLUMN "New Col" VARCHAR(65535)'
    ]


def test_strict_refuses_a_column_the_table_lacks():
    message = _refused([("id", "BIGINT")], pl.DataFrame({"id": [1], "x": [1]}), "strict")
    assert "new column 'x'" in message


def test_a_column_is_matched_whatever_its_case():
    changed, session = _evolve(
        [("id", "BIGINT")], pl.DataFrame({"ID": [1]}), "strict"
    )
    assert changed == [] and session.executed == []


@pytest.mark.parametrize("evolution", ["strict", "update"])
def test_a_wider_number_whose_values_fit_is_left_to_the_load(evolution):
    changed, session = _evolve(
        [("id", "INTEGER"), ("amount", "DECIMAL(6,2)")],
        pl.DataFrame({"id": [2_000_000_000], "amount": [1234.56]}).with_columns(
            pl.col("amount").cast(pl.Decimal(38, 2))
        ),
        evolution,
    )
    assert changed == [] and session.executed == []


@pytest.mark.parametrize("evolution", ["strict", "update"])
def test_a_wider_number_whose_values_do_not_fit_is_refused(evolution):
    message = _refused(
        [("id", "INTEGER")], pl.DataFrame({"id": [3_000_000_000]}), evolution
    )
    assert "column 'id' from INTEGER to BIGINT" in message


@pytest.mark.parametrize("evolution", ["strict", "update"])
def test_a_change_of_kind_is_refused(evolution):
    _refused([("id", "BIGINT")], pl.DataFrame({"id": ["a"]}), evolution)
    _refused([("x", "REAL")], pl.DataFrame({"x": [1.5]}), evolution)


@pytest.mark.parametrize("evolution", ["strict", "update"])
def test_text_that_fits_a_shorter_column_is_left_to_the_load(evolution):
    changed, session = _evolve(
        [("name", "VARCHAR(8)"), ("code", "CHAR(3)")],
        pl.DataFrame({"name": ["abcdefgh"], "code": ["abc"]}),
        evolution,
    )
    assert changed == [] and session.executed == []


def _lengthen(stored, frame: pl.DataFrame, marker=None):
    session = FakeSession({_TABLE: stored})
    warehouse = RedshiftWarehouse(session, "public", "default")
    return warehouse.lengthen("t", frame.lazy(), marker), session


def test_a_varchar_the_batch_outgrew_is_lengthened_to_the_longest():
    lengthened, session = _lengthen(
        [("id", "BIGINT"), ("Name", "VARCHAR(8)"), ("code", "VARCHAR(8)")],
        pl.DataFrame({"id": [1, 2], "NAME": ["abcdefghi", None], "code": ["a", "b"]}),
    )
    assert lengthened == ["Name"]
    assert session.executed == [
        'ALTER TABLE "public"."t" ALTER COLUMN "Name" TYPE VARCHAR(65535)'
    ]


def test_length_is_counted_in_bytes():
    lengthened, _ = _lengthen(
        [("name", "VARCHAR(5)")], pl.DataFrame({"name": ["ñandú"]})
    )
    assert lengthened == ["name"]


@pytest.mark.parametrize(
    "stored,frame",
    [
        ([("name", "VARCHAR(8)")], pl.DataFrame({"name": ["abcdefgh"]})),
        ([("name", "VARCHAR(8)")], pl.DataFrame({"name": [None]}, schema={"name": pl.String})),
        ([("name", "VARCHAR(65535)")], pl.DataFrame({"name": ["x" * 100]})),
        ([("name", "CHAR(3)")], pl.DataFrame({"name": ["abcd"]})),
        ([("name", "VARCHAR(8)")], pl.DataFrame({"other": ["abcdefghi"]})),
        ([("n", "VARCHAR(8)")], pl.DataFrame({"n": [123456789]})),
    ],
)
def test_nothing_else_is_lengthened(stored, frame):
    lengthened, session = _lengthen(stored, frame)
    assert lengthened == [] and session.executed == []


def test_the_marker_is_not_lengthened():
    lengthened, _ = _lengthen(
        [("op", "VARCHAR(1)")], pl.DataFrame({"OP": ["insert"]}), marker="op"
    )
    assert lengthened == []


def test_a_table_with_no_short_varchar_is_not_read_for_lengths():
    class _Unreadable:
        def collect_schema(self):
            return {"name": pl.String()}

        def select(self, *args):
            raise AssertionError("the frame was read")

    session = FakeSession({_TABLE: [("name", "VARCHAR(65535)")]})
    warehouse = RedshiftWarehouse(session, "public", "default")
    assert warehouse.lengthen("t", _Unreadable()) == []


def test_once_lengthened_the_column_reads_as_the_batch():
    stored = [("id", "BIGINT"), ("name", "VARCHAR(8)")]
    frame = pl.DataFrame({"id": [1], "name": ["abcdefghi"], "extra": [1]})
    session = FakeSession({_TABLE: stored})
    warehouse = RedshiftWarehouse(session, "public", "default")
    warehouse.lengthen("t", frame.lazy())
    columns, batch = _batch(frame)
    assert warehouse.evolve("t", columns, batch, "update") == ["extra"]
    assert session.executed == [
        'ALTER TABLE "public"."t" ALTER COLUMN "name" TYPE VARCHAR(65535)',
        'ALTER TABLE "public"."t" ADD COLUMN "extra" BIGINT',
    ]


def test_strict_leaves_a_varchar_the_batch_outgrew_to_the_load():
    changed, session = _evolve(
        [("name", "VARCHAR(8)")], pl.DataFrame({"name": ["abcdefghi"]}), "strict"
    )
    assert changed == [] and session.executed == []


def test_update_refuses_text_a_char_cannot_take():
    _refused([("code", "CHAR(3)")], pl.DataFrame({"code": ["abcd"]}), "update")


def test_a_batch_with_no_rows_fits_any_column():
    frame = pl.DataFrame({"id": pl.Series([], dtype=pl.Int64)})
    changed, session = _evolve([("id", "SMALLINT")], frame, "strict")
    assert changed == [] and session.executed == []


def test_the_marker_is_never_added():
    session = FakeSession({_TABLE: [("id", "BIGINT")]})
    warehouse = RedshiftWarehouse(session, "public", "default")
    changed = _iceberg.evolve(
        warehouse,
        '"public"."t"',
        [("id", "BIGINT"), ("OP", "VARCHAR(65535)")],
        Batch(),
        "update",
        marker="op",
    )
    assert changed == [] and session.executed == []
