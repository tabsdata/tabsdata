#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import hashlib

import polars as pl
import pytest

from tabsdatak.tableframe import TableFrame, functions as td
from tabsdatak.tableframe._engine.column.selection import keeps_rows
from tabsdatak.tableframe._engine.taxonomy.frame import CreationMode
from tabsdatak.tableframe.expr import Expr

pytestmark = pytest.mark.tableframe

ENGINES = ["in-memory", "streaming"]
EMPTY = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


def _frame(data: dict, schema: dict | None = None) -> TableFrame:
    return TableFrame.from_polars(pl.LazyFrame(data, schema=schema))


def _digests(frame: TableFrame, expression: Expr, engine: str = "streaming") -> list:
    selected = frame.select(expression.alias("out"))
    return selected._to_polars_lf().collect(engine=engine)["out"].to_list()


def _expected(value: str | bytes | None) -> str | None:
    if value is None:
        return None
    data = value.encode() if isinstance(value, str) else value
    return hashlib.sha256(data).hexdigest()


def test_sha256_gives_the_known_digests():
    frame = _frame({"text": ["", "abc"]})
    assert _digests(frame, td.sha256(td.col("text"))) == [EMPTY, ABC]
    assert _digests(frame, td.sha256("text")) == [EMPTY, ABC]


@pytest.mark.parametrize("engine", ENGINES)
def test_sha256_of_strings_matches_hashlib(engine):
    values = ["", "abc", None, "€", "a" * 10_000, "línea\nnueva", "\x00"]
    frame = _frame({"text": values})
    digests = _digests(frame, td.sha256(td.col("text")), engine)
    assert digests == [_expected(value) for value in values]
    assert all(len(digest) == 64 for digest in digests if digest is not None)


@pytest.mark.parametrize("engine", ENGINES)
def test_sha256_of_binary_values_matches_hashlib(engine):
    values = [b"", b"abc", None, b"\x00\xff", bytes(range(256))]
    frame = _frame({"raw": values})
    digests = _digests(frame, td.sha256(td.col("raw")), engine)
    assert digests == [_expected(value) for value in values]


def test_sha256_of_a_string_is_the_digest_of_its_bytes():
    frame = _frame({"text": ["abc", "€", None]})
    of_text = _digests(frame, td.sha256(td.col("text")))
    of_bytes = _digests(frame, td.sha256(td.col("text").cast(pl.Binary)))
    assert of_text == of_bytes


@pytest.mark.parametrize("engine", ENGINES)
def test_sha256_gives_every_row_its_own_digest(engine):
    rows = 50_000
    frame = _frame({"n": range(rows)})
    digests = _digests(frame, td.sha256(td.col("n").cast(pl.String)), engine)
    assert digests[:3] == [_expected(str(row)) for row in range(3)]
    assert digests[-1] == _expected(str(rows - 1))
    assert len(set(digests)) == rows


def test_sha256_of_an_empty_frame_is_empty():
    frame = _frame({"text": []}, schema={"text": pl.String})
    assert _digests(frame, td.sha256(td.col("text"))) == []


def test_sha256_of_a_row_hashes_its_json():
    frame = _frame({"id": [1, 2], "g": ["x", None]})
    row = td.sha256(td.struct("id", "g").struct.json_encode())
    assert _digests(frame, row) == [
        _expected('{"id":1,"g":"x"}'),
        _expected('{"id":2,"g":null}'),
    ]


def test_sha256_of_every_user_column_is_stable_across_runs():
    def digests() -> list:
        data = pl.LazyFrame({"id": [1, 2], "g": ["x", "y"]})
        frame = TableFrame._build(data, CreationMode.RAW, idx=0)
        return _digests(frame, td.sha256(td.struct(td.all()).struct.json_encode()))

    assert digests() == digests()
    assert digests()[0] == _expected('{"id":1,"g":"x"}')


@pytest.mark.parametrize("dtype", [pl.Int64, pl.Float64, pl.Boolean, pl.Date])
def test_sha256_rejects_other_types(dtype):
    frame = _frame({"v": [None]}, schema={"v": dtype})
    with pytest.raises(pl.exceptions.ComputeError, match="string or binary"):
        _digests(frame, td.sha256(td.col("v")))


def test_sha256_keeps_each_row_in_place():
    digest = td.sha256(td.col("text"))
    assert type(digest) is Expr
    assert keeps_rows(["text", digest._inner])
    sorted_digest = td.sha256(td.col("text").sort_by("text"))
    assert not keeps_rows(["text", sorted_digest._inner])
