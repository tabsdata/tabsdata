#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import io
import json
from dataclasses import fields
from datetime import date
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import url2pathname

import polars as pl
import pyarrow as pa
import pytest

from tabsdatak.common._storage.failures import recorded
from tabsdatak.common._storage.landed import (
    MetadataKind,
    StoredMetadata,
    StoredMetadataError,
    decode_dtype,
    encode_dtype,
    parse,
)
from tabsdatak.server._tdrunner.function._commons.document.message.request import (
    Info,
    Location,
)
from tabsdatak.server._tdrunner.function._commons.manifests.input import InputRecord
from tabsdatak.server._tdrunner.function._handlers.landing import (
    LandedInputs,
    Landing,
    MetadataMismatchError,
    NotLandedError,
)
from tabsdatak.spi import (
    CsvParseOptions,
    DropColumnsRule,
    FrameMetadata,
    Layout,
    LazyFrameInput,
    PrefixColumnsRule,
    SourceFormat,
    SystemColumnsInception,
)
from test_tabsdatak.server.test_tdrunner.test_function.conftest import info_payload

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]


def landing(root: Path) -> Landing:
    return Landing(Location(uri=(root / "landing").as_uri(), env_prefix="ROOT"))


def local(location: Location) -> Path:
    return Path(url2pathname(urlparse(location.uri).path))


def land(root: Path, frame: pl.LazyFrame, metadata=None, *, position=0, index=0):
    return landing(root).land(position, index, LazyFrameInput(frame, metadata))


def stored(location: Location) -> dict:
    rows = pl.read_parquet(local(location)).iter_rows()
    return {kind: json.loads(content) for kind, content in rows}


def test_data_lands_with_its_own_types_and_its_metadata(tmp_path):
    frame = pl.LazyFrame(
        {
            "id": [1, 2, 3],
            "day": [date(2026, 1, 1), date(2026, 1, 2), date(2026, 1, 3)],
        },
    )
    landed = land(tmp_path, frame, FrameMetadata(columns={"@query": "select 1"}))
    assert landed.rows == 3
    assert landed.data.uri.endswith("/landing/0.0.t")
    assert landed.metadata.uri.endswith("/landing/0.0.m")
    assert pl.read_parquet(local(landed.data)).equals(frame.collect())
    assert pl.read_parquet(local(landed.metadata)).schema == pl.Schema(
        {"kind": pl.String, "content": pl.String},
    )
    assert stored(landed.metadata) == {
        "layout": "columnar",
        "typed": True,
        "columns": {"@query": "select 1"},
        "inception": "create_all",
        "known": True,
    }


def test_data_without_metadata_is_served_as_it_landed(tmp_path):
    frame = pl.LazyFrame({"id": [1, 2]})
    landed = land(tmp_path, frame)
    served, metadata = landed.table.scan()
    assert served.collect().equals(frame.collect())
    assert metadata == FrameMetadata()


def test_strings_land_as_they_are_and_are_served_with_the_schema(tmp_path):
    source = tmp_path / "orders.csv"
    source.write_text("id,paid,day\n00123,true,31-01-2024\n7,False,01-02-2024\n")
    schema = pl.scan_csv(
        source,
        infer_schema_length=None,
        try_parse_dates=True,
    ).collect_schema()
    landed = land(
        tmp_path, pl.scan_csv(source, infer_schema=False), FrameMetadata(schema)
    )
    assert pl.read_parquet(local(landed.data)).to_dict(as_series=False) == {
        "id": ["00123", "7"],
        "paid": ["true", "False"],
        "day": ["31-01-2024", "01-02-2024"],
    }
    assert stored(landed.metadata)["schema"] == {
        "id": "Int64",
        "paid": "Boolean",
        "day": "Date",
    }
    served, metadata = landed.table.scan()
    assert served.collect().equals(pl.read_csv(source, schema=schema))
    assert metadata.schema == schema


def test_columns_already_of_their_type_are_served_as_they_are(tmp_path):
    frame = pl.LazyFrame({"id": ["1"], "amount": [2.5]})
    schema = pl.Schema({"id": pl.Int64, "amount": pl.Float64})
    served, _ = land(tmp_path, frame, FrameMetadata(schema)).table.scan()
    assert served.collect().to_dict(as_series=False) == {"id": [1], "amount": [2.5]}


def test_an_empty_frame_lands_with_no_rows(tmp_path):
    frame = pl.LazyFrame(schema={"id": pl.Int64})
    landed = land(tmp_path, frame)
    assert landed.rows == 0
    assert pl.read_parquet(local(landed.data)).schema == frame.collect_schema()


def test_a_schema_must_name_the_data_columns(tmp_path):
    with pytest.raises(MetadataMismatchError, match=r"names columns \['code'\]"):
        land(
            tmp_path,
            pl.LazyFrame({"id": ["1"]}),
            FrameMetadata(pl.Schema({"code": pl.Int64})),
        )


def test_columns_of_another_type_are_cast_to_theirs(tmp_path):
    frame = pl.LazyFrame({"id": [1], "flag": [1]})
    schema = pl.Schema({"id": pl.Float64, "flag": pl.Boolean})
    served, _ = land(tmp_path, frame, FrameMetadata(schema)).table.scan()
    assert served.collect().to_dict(as_series=False) == {
        "id": [1.0],
        "flag": [True],
    }


def test_a_value_that_cannot_be_cast_fails_when_served(tmp_path):
    frame = pl.LazyFrame({"id": [300]})
    landed = land(tmp_path, frame, FrameMetadata(pl.Schema({"id": pl.Int8})))
    served, _ = landed.table.scan()
    with pytest.raises(pl.exceptions.InvalidOperationError):
        served.collect()


def test_metadata_learnt_while_streaming_is_asked_for_once_the_data_landed(
    tmp_path,
):
    streamed: list[str] = []

    def batches():
        for value in ("1", "2"):
            streamed.append(value)
            yield pa.record_batch({"id": [value]})

    def metadata() -> FrameMetadata:
        assert streamed == ["1", "2"]
        return FrameMetadata(pl.Schema({"id": pl.Int64}))

    reader = pa.RecordBatchReader.from_batches(
        pa.schema({"id": pa.string()}),
        batches(),
    )
    landed = land(tmp_path, pl.scan_arrow_c_stream(reader), metadata)
    assert landed.rows == 2
    assert stored(landed.metadata)["schema"] == {"id": "Int64"}


def test_metadata_learnt_while_streaming_must_match_the_data(tmp_path):
    with pytest.raises(MetadataMismatchError, match=r"names columns \['code'\]"):
        land(
            tmp_path,
            pl.LazyFrame({"id": ["1"]}),
            lambda: FrameMetadata(pl.Schema({"code": pl.Int64})),
        )


class SourceError(ValueError):
    pass


def failing_stream(record: bool) -> pl.LazyFrame:
    schema = pa.schema({"a": pa.int64()})

    def batches():
        yield pa.record_batch({"a": [1]}, schema=schema)
        raise SourceError("the source broke")

    items = recorded(batches()) if record else batches()
    return pl.scan_arrow_c_stream(pa.RecordBatchReader.from_batches(schema, items))


def test_a_recorded_source_error_reaches_the_caller_as_itself(tmp_path):
    with pytest.raises(SourceError, match="the source broke") as raised:
        land(tmp_path, failing_stream(record=True))
    assert isinstance(raised.value.__cause__, pl.exceptions.PolarsError)


def test_an_unrecorded_source_error_stays_a_polars_error(tmp_path):
    with pytest.raises(pl.exceptions.PolarsError, match="the source broke"):
        land(tmp_path, failing_stream(record=False))


def test_ndjson_lands_as_lines_and_is_served_as_their_fields(tmp_path):
    lines = pl.LazyFrame({"line": ['{"id": 1, "name": "a"}', '{"id": 2}']})
    landed = land(
        tmp_path,
        lines,
        FrameMetadata(
            pl.Schema({"id": pl.Int64, "name": pl.String}),
            layout=Layout.SERIALIZED,
            format=SourceFormat.NDJSON,
            typed=False,
        ),
    )
    assert pl.read_parquet(local(landed.data)).equals(lines.collect())
    served, _ = landed.table.scan()
    assert served.collect().to_dict(as_series=False) == {
        "id": [1, 2],
        "name": ["a", None],
    }


@pytest.mark.parametrize(
    "frame, schema, match",
    [
        (
            pl.LazyFrame({"a": ["{}"], "b": ["{}"]}),
            pl.Schema({"a": pl.Int64}),
            "serialized data lands as one String column",
        ),
        (
            pl.LazyFrame({"line": [1]}),
            pl.Schema({"a": pl.Int64}),
            "serialized data lands as one String column",
        ),
        (
            pl.LazyFrame({"line": ["{}"]}),
            None,
            "serialized data is served with a schema",
        ),
    ],
    ids=["two columns", "typed column", "no schema"],
)
def test_serialized_data_is_one_string_column_served_with_a_schema(
    tmp_path, frame, schema, match
):
    with pytest.raises(MetadataMismatchError, match=match):
        land(
            tmp_path,
            frame,
            FrameMetadata(
                schema,
                layout=Layout.SERIALIZED,
                format=SourceFormat.NDJSON,
                typed=False,
            ),
        )


def test_serialized_rows_of_a_format_not_split_when_served_are_refused(tmp_path):
    with pytest.raises(MetadataMismatchError, match="serialized CSV rows"):
        land(
            tmp_path,
            pl.LazyFrame({"line": ["1,a"]}),
            FrameMetadata(
                pl.Schema({"id": pl.Int64, "name": pl.String}),
                layout=Layout.SERIALIZED,
                format=SourceFormat.CSV,
                typed=False,
            ),
        )


TYPES = [
    pl.Null(),
    pl.Boolean(),
    pl.Int8(),
    pl.Int128(),
    pl.UInt64(),
    pl.Float32(),
    pl.Float64(),
    pl.String(),
    pl.Binary(),
    pl.Date(),
    pl.Time(),
    pl.Datetime("us"),
    pl.Datetime("ns", "Europe/Madrid"),
    pl.Duration("ms"),
    pl.Decimal(10, 2),
    pl.Enum(["a", "b"]),
    pl.List(pl.Int64),
    pl.Array(pl.Float64, 3),
    pl.Struct({"x": pl.Int64, "y": pl.List(pl.Struct({"z": pl.String}))}),
]


@pytest.mark.parametrize("dtype", TYPES, ids=[str(dtype) for dtype in TYPES])
def test_a_stored_type_reads_back_as_it_was(dtype):
    encoded = json.loads(json.dumps(encode_dtype(dtype)))
    assert decode_dtype(encoded) == dtype


def test_stored_metadata_reads_back_as_it_was():
    metadata = FrameMetadata(
        pl.Schema({"b": pl.Struct({"y": pl.Int64, "x": pl.Date}), "a": pl.String}),
        format=SourceFormat.CSV,
        typed=False,
        parsing=CsvParseOptions(decimal_comma=True),
        columns={"@file": "a.json", "@size": 7},
    )
    read = StoredMetadata.read(StoredMetadata.of(metadata))
    assert read == metadata
    assert list(read.schema) == ["b", "a"]
    assert list(read.schema["b"].to_schema()) == ["y", "x"]


@pytest.mark.parametrize("inception", list(SystemColumnsInception))
def test_stored_columns_rules_read_back_in_their_order(inception):
    metadata = FrameMetadata(
        rules=(
            DropColumnsRule(r"\$td\..*"),
            PrefixColumnsRule(r"@td\..*", "_remote_"),
            DropColumnsRule(r"_remote_@td\.origin\..*"),
            PrefixColumnsRule(".*", "_"),
        ),
        inception=inception,
    )
    assert StoredMetadata.read(StoredMetadata.of(metadata)) == metadata


def test_columns_rules_are_stored_tagged_with_their_kind():
    metadata = FrameMetadata(
        rules=(
            DropColumnsRule(r"\$td\..*"),
            PrefixColumnsRule(r"@td\..*", "_remote_"),
        ),
        inception=SystemColumnsInception.CREATE_MISSING,
    )
    stored = {
        kind: json.loads(content)
        for kind, content in StoredMetadata.of(metadata).iter_rows()
    }
    assert stored["rules"] == [
        {"rule": "drop", "pattern": r"\$td\..*"},
        {"rule": "prefix", "pattern": r"@td\..*", "prefix": "_remote_"},
    ]
    assert stored["inception"] == "create_missing"


def test_metadata_without_columns_rules_stores_none():
    stored = StoredMetadata.of(FrameMetadata())
    assert "rules" not in stored["kind"].to_list()


def test_metadata_stored_before_the_columns_rules_reads_with_their_defaults():
    stored = StoredMetadata.of(FrameMetadata()).filter(
        ~pl.col("kind").is_in(["rules", "inception", "known"])
    )
    read = StoredMetadata.read(stored)
    assert read.rules == ()
    assert read.inception is SystemColumnsInception.CREATE_ALL
    assert read.known is True


@pytest.mark.parametrize("known", [True, False])
def test_whether_the_columns_are_known_is_stored(known):
    stored = StoredMetadata.of(FrameMetadata(known=known))
    assert dict(stored.iter_rows())["known"] == json.dumps(known)
    assert StoredMetadata.read(stored).known is known


@pytest.mark.parametrize("content", ['"false"', "0", "null"])
def test_a_stored_known_that_is_not_a_boolean_is_refused(content):
    with pytest.raises(StoredMetadataError):
        StoredMetadata.read(pl.DataFrame({"kind": ["known"], "content": [content]}))


@pytest.mark.parametrize(
    "content",
    [
        '{"rule": "drop", "pattern": ".*"}',
        '[{"rule": "keep", "pattern": ".*"}]',
        '[{"pattern": ".*"}]',
        '[{"rule": "drop"}]',
        '[{"rule": "drop", "pattern": 1}]',
        '[{"rule": "prefix", "pattern": ".*"}]',
        '[{"rule": "prefix", "pattern": ".*", "prefix": "p_"}]',
        '[{"rule": "drop", "pattern": "(unclosed"}]',
    ],
    ids=[
        "no list",
        "unknown rule",
        "no rule",
        "no pattern",
        "pattern no string",
        "prefix without a prefix",
        "invalid prefix",
        "invalid pattern",
    ],
)
def test_unknown_stored_columns_rules_are_refused(content):
    with pytest.raises(StoredMetadataError):
        StoredMetadata.read(pl.DataFrame({"kind": ["rules"], "content": [content]}))


def test_an_unknown_stored_system_columns_inception_is_refused():
    with pytest.raises(StoredMetadataError):
        StoredMetadata.read(
            pl.DataFrame({"kind": ["inception"], "content": ['"create_some"']})
        )


LEGACY_STORED_METADATA = {
    "schema": (
        '{"b": {"Struct": {"y": "Int64", "x": "Date"}}, "a": "String", '
        '"t": {"Datetime": {"time_unit": "us", "time_zone": "UTC"}}, '
        '"u": {"Duration": {"time_unit": "ms"}}, '
        '"d": {"Decimal": {"precision": 10, "scale": 2}}, '
        '"l": {"List": "Int8"}, '
        '"r": {"Array": {"inner": "Float64", "shape": [2]}}, '
        '"e": {"Enum": ["x", "y"]}, "n": "Null"}'
    ),
    "layout": '"columnar"',
    "format": '"csv"',
    "typed": "false",
    "parsing": '{"decimal_comma": true}',
    "columns": '{"@file": "a.json", "@size": 7, "@ratio": 0.5, "@ok": true}',
}


def test_metadata_stored_by_earlier_versions_reads_and_stores_the_same():
    legacy = pl.DataFrame({
        "kind": list(LEGACY_STORED_METADATA),
        "content": list(LEGACY_STORED_METADATA.values()),
    })
    read = StoredMetadata.read(legacy)
    assert read == FrameMetadata(
        pl.Schema({
            "b": pl.Struct({"y": pl.Int64, "x": pl.Date}),
            "a": pl.String,
            "t": pl.Datetime("us", "UTC"),
            "u": pl.Duration("ms"),
            "d": pl.Decimal(10, 2),
            "l": pl.List(pl.Int8),
            "r": pl.Array(pl.Float64, 2),
            "e": pl.Enum(["x", "y"]),
            "n": pl.Null,
        }),
        format=SourceFormat.CSV,
        typed=False,
        parsing=CsvParseOptions(decimal_comma=True),
        columns={"@file": "a.json", "@size": 7, "@ratio": 0.5, "@ok": True},
    )
    stored = {
        kind: json.loads(content)
        for kind, content in StoredMetadata.of(read).iter_rows()
    }
    assert stored.pop("inception") == "create_all"
    assert stored.pop("known") is True
    assert stored == {
        kind: json.loads(content) for kind, content in LEGACY_STORED_METADATA.items()
    }


def test_each_frame_metadata_field_is_stored_as_the_kind_named_after_it():
    assert [kind.value for kind in MetadataKind] == [
        field.name for field in fields(FrameMetadata)
    ]


def test_a_type_that_cannot_be_stored_is_refused_at_landing(tmp_path):
    frame = pl.LazyFrame({"o": ["a"]}, schema={"o": pl.Categorical})
    with pytest.raises(MetadataMismatchError, match="cannot be stored"):
        land(tmp_path, frame, FrameMetadata(frame.collect_schema()))


@pytest.mark.parametrize(
    "kind, content",
    [
        ("layout", '"rows"'),
        ("format", '"xml"'),
        ("typed", '"yes"'),
        ("parsing", '{"decimal_comma": true}'),
        ("units", "{}"),
    ],
    ids=["layout", "format", "typed", "parsing without format", "kind"],
)
def test_unknown_stored_metadata_is_refused(kind, content):
    with pytest.raises(StoredMetadataError):
        StoredMetadata.read(pl.DataFrame({"kind": [kind], "content": [content]}))


# --- serving ------------------------------------------------------------------

COLUMNS = {
    "integers": ["1", "-2", "00123"],
    "large integers": ["99999999999999999999", "1"],
    "floats": ["1.5", "1e3", "inf"],
    "booleans": ["TRUE", "false", "True"],
    "dates": ["2024-01-31", "2024-02-01"],
    "day first dates": ["31-01-2024", "01-02-2024"],
    "dotted dates": ["31.01.2024", "01.02.2024"],
    "datetimes": ["2024-01-31 10:00:00", "2024-02-01 11:30:00.123456"],
    "zoned datetimes": ["2024-01-31T10:00:00+02:00", "2024-02-01T10:00:00Z"],
    "times": ["10:00:00", "11:00:00.5"],
    "short times": ["10:00", "11:30"],
    "texts": ["a", "b"],
    "missing values": ["", "1"],
}


def csv_of(values: list[str]) -> str:
    return "c\n" + "\n".join(values) + "\n"


@pytest.mark.parametrize("values", COLUMNS.values(), ids=COLUMNS.keys())
def test_parse_reads_strings_as_polars_reads_the_csv(values):
    expected = pl.read_csv(
        io.StringIO(csv_of(values)),
        infer_schema_length=None,
        try_parse_dates=True,
    )
    strings = pl.read_csv(io.StringIO(csv_of(values)), infer_schema=False)
    served = strings.select(parse("c", expected.schema["c"]))
    assert served.equals(expected)


def test_a_column_polars_cannot_read_fails_the_same_way():
    mixed = csv_of(["10:00:00", "11:30"])
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.read_csv(io.StringIO(mixed), infer_schema_length=None, try_parse_dates=True)
    strings = pl.read_csv(io.StringIO(mixed), infer_schema=False)
    with pytest.raises(pl.exceptions.InvalidOperationError):
        strings.select(parse("c", pl.Time))


@pytest.mark.parametrize(
    "value, dtype",
    [
        ("yes", pl.Boolean),
        ("x", pl.Int64),
        ("2024-13-45", pl.Date),
    ],
)
def test_parse_refuses_a_value_of_another_type(value, dtype):
    with pytest.raises(pl.exceptions.PolarsError):
        pl.DataFrame({"c": [value]}).select(parse("c", dtype))


@pytest.mark.parametrize(
    "values",
    [["1,5", "-2,25"], ["1e3", "0,5"], ["7", "8,0"]],
    ids=["fractions", "exponent", "mixed"],
)
def test_parse_reads_decimal_comma_floats_as_polars_reads_the_csv(values):
    text = csv_of(values)
    options = {"separator": ";", "decimal_comma": True}
    expected = pl.read_csv(io.StringIO(text), infer_schema_length=None, **options)
    assert expected.schema["c"] == pl.Float64
    strings = pl.read_csv(io.StringIO(text), infer_schema=False, **options)
    served = strings.select(parse("c", pl.Float64, decimal_comma=True))
    assert served.equals(expected)


def test_decimal_comma_strings_are_served_as_floats(tmp_path):
    source = tmp_path / "prices.csv"
    source.write_text("price;name\n1,5;a\n2,25;b\n")
    landed = land(
        tmp_path,
        pl.scan_csv(source, infer_schema=False, separator=";").select("price"),
        FrameMetadata(
            pl.Schema({"price": pl.Float64}),
            format=SourceFormat.CSV,
            typed=False,
            parsing=CsvParseOptions(decimal_comma=True),
        ),
    )
    served, metadata = landed.table.scan()
    assert served.collect()["price"].to_list() == [1.5, 2.25]
    assert metadata.parsing == CsvParseOptions(decimal_comma=True)


def test_parse_options_default_to_the_formats(tmp_path):
    landed = land(
        tmp_path,
        pl.LazyFrame({"id": ["1"]}),
        FrameMetadata(
            pl.Schema({"id": pl.Int64}), format=SourceFormat.CSV, typed=False
        ),
    )
    assert stored(landed.metadata)["parsing"] == {"decimal_comma": False}
    _, metadata = landed.table.scan()
    assert metadata.parsing == CsvParseOptions()


def landed_record(
    root: Path, position: int, index: int, values: list[int]
) -> InputRecord:
    landed = land(
        root,
        pl.LazyFrame({"id": values}),
        FrameMetadata(columns={"@part": index}),
        position=position,
        index=index,
    )
    return InputRecord(location=landed.data, metadata_location=landed.metadata)


def test_landed_inputs_get_their_metadata_and_system_columns(tmp_path):
    info = Info.model_validate(info_payload())
    record = landed_record(tmp_path, 0, 0, [1, 2])
    served = LandedInputs(info).scan(record).frame.collect()
    expected = (
        LandedInputs(info).stamp(pl.LazyFrame({"id": [1, 2]}), {"@part": 0}).collect()
    )
    assert served.columns == expected.columns
    assert served.select("id", "@td.@part").equals(expected.select("id", "@td.@part"))


def test_landed_inputs_number_every_file_from_one_sequence(tmp_path):
    inputs = LandedInputs(Info.model_validate(info_payload()))
    for index in range(3):
        inputs.scan(landed_record(tmp_path, 0, index, [index]))
    assert inputs.idx.index == 3


def test_a_record_without_landed_data_cannot_be_served(tmp_path):
    inputs = LandedInputs(Info.model_validate(info_payload()))
    with pytest.raises(NotLandedError):
        inputs.scan(InputRecord())


# --- columns rules and system columns inception --------------------------------

FOREIGN_RULES = (
    DropColumnsRule(r"\$td\..*"),
    PrefixColumnsRule(r"@td\..*", "_remote_"),
)


def system_columns(names: list[str]) -> list[str]:
    return [name for name in names if name.startswith("$td.")]


def connector_columns(names: list[str]) -> list[str]:
    return [name for name in names if name.startswith("@td.")]


def serve_remote(root: Path, metadata: FrameMetadata) -> tuple[pl.DataFrame, ...]:
    info = Info.model_validate(info_payload())
    remote = (
        LandedInputs(info)
        .stamp(pl.LazyFrame({"id": [1, 2]}), {"@part": 7})
        .with_columns(
            pl.lit("f").alias("$td.future.x"),
            pl.lit(9).alias("@td.new.y"),
        )
        .collect()
    )
    landed = land(root, remote.lazy(), metadata)
    record = InputRecord(location=landed.data, metadata_location=landed.metadata)
    served = LandedInputs(info).scan(record).frame.collect()
    local = LandedInputs(info).stamp(pl.LazyFrame({"id": [1]}), None).collect()
    return remote, served, local


def test_a_remote_table_is_served_with_only_its_own_system_columns(tmp_path):
    remote, served, local = serve_remote(
        tmp_path,
        FrameMetadata(columns={"@page": 3}, rules=FOREIGN_RULES),
    )
    assert system_columns(remote.columns)
    assert system_columns(served.columns) == system_columns(local.columns)
    assert "$td.future.x" not in served.columns
    assert served["$td.id"].to_list() != remote["$td.id"].to_list()
    assert connector_columns(served.columns) == ["@td.@page"]
    assert served["@td.@page"].to_list() == [3, 3]
    assert served["_remote_@td.@part"].to_list() == [7, 7]
    assert served["_remote_@td.new.y"].to_list() == [9, 9]
    assert served["id"].to_list() == [1, 2]


def test_a_remote_table_keeps_the_system_columns_it_has_when_creating_the_missing(
    tmp_path,
):
    remote, served, local = serve_remote(
        tmp_path,
        FrameMetadata(
            rules=(PrefixColumnsRule(r"@td\..*", "_remote_"),),
            inception=SystemColumnsInception.CREATE_MISSING,
        ),
    )
    assert set(system_columns(local.columns)) <= set(served.columns)
    assert served["$td.id"].to_list() == remote["$td.id"].to_list()
    assert served["$td.future.x"].to_list() == ["f", "f"]
    assert connector_columns(served.columns) == []
    assert served["_remote_@td.@part"].to_list() == [7, 7]


def test_a_remote_table_creates_every_system_column_by_default(tmp_path):
    remote, served, _ = serve_remote(
        tmp_path,
        FrameMetadata(rules=(PrefixColumnsRule(r"@td\..*", "_remote_"),)),
    )
    assert served["$td.id"].to_list() != remote["$td.id"].to_list()


COLLIDING = pl.LazyFrame({"@td.page": [1], "_remote_@td.page": [2]})


def test_columns_rules_naming_two_columns_alike_are_refused_at_landing(tmp_path):
    metadata = FrameMetadata(rules=FOREIGN_RULES[1:])
    with pytest.raises(MetadataMismatchError, match="_remote_@td.page"):
        land(tmp_path, COLLIDING, metadata)


def test_columns_rules_learnt_while_streaming_are_checked_once_landed(tmp_path):
    metadata = FrameMetadata(rules=FOREIGN_RULES[1:])
    with pytest.raises(MetadataMismatchError, match="_remote_@td.page"):
        land(tmp_path, COLLIDING, lambda: metadata)


def test_columns_rules_apply_to_the_columns_the_schema_serves(tmp_path):
    frame = pl.LazyFrame({"@td.page": ["1"], "id": ["2"]})
    metadata = FrameMetadata(
        pl.Schema({"@td.page": pl.Int64, "id": pl.Int64}),
        format=SourceFormat.CSV,
        typed=False,
        rules=FOREIGN_RULES,
    )
    landed = land(tmp_path, frame, metadata)
    record = InputRecord(location=landed.data, metadata_location=landed.metadata)
    inputs = LandedInputs(Info.model_validate(info_payload()))
    served = inputs.scan(record).frame.collect()
    assert served.select("_remote_@td.page", "id").row(0) == (1, 2)


# --- frames of unknown columns -------------------------------------------------


def unknown_record(root: Path) -> InputRecord:
    landed = land(
        root,
        pl.LazyFrame(),
        FrameMetadata(columns={"@page": 3}, known=False),
    )
    return InputRecord(location=landed.data, metadata_location=landed.metadata)


def test_an_empty_frame_of_unknown_columns_is_served_with_the_added_columns(
    tmp_path,
):
    info = Info.model_validate(info_payload())
    scanned = LandedInputs(info).scan(unknown_record(tmp_path))
    served = scanned.frame.collect()
    local = LandedInputs(info).stamp(pl.LazyFrame({"id": [1]}), None).collect()
    assert not scanned.known
    assert served.height == 0
    assert system_columns(served.columns) == system_columns(local.columns)
    assert connector_columns(served.columns) == ["@td.@page"]


def test_a_frame_landed_without_metadata_is_known(tmp_path):
    inputs = LandedInputs(Info.model_validate(info_payload()))
    assert inputs.scan(landed_record(tmp_path, 0, 0, [1])).known


def test_a_frame_of_unknown_columns_with_rows_is_refused_at_landing(tmp_path):
    with pytest.raises(MetadataMismatchError, match="must be empty"):
        land(tmp_path, pl.LazyFrame({"id": [1]}), FrameMetadata(known=False))


def test_unknown_columns_learnt_while_streaming_are_checked_once_landed(tmp_path):
    with pytest.raises(MetadataMismatchError, match="must be empty"):
        land(tmp_path, pl.LazyFrame({"id": [1]}), lambda: FrameMetadata(known=False))
