#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from functools import cache
from typing import Annotated, Any

import polars as pl
from pydantic import (
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    StrictBool,
    TypeAdapter,
)
from pydantic_core import PydanticSerializationError

from tabsdatak.common._storage.frames import FrameLocator
from tabsdatak.spi import (
    ColumnsRule,
    CsvParseOptions,
    DropColumnsRule,
    FrameMetadata,
    Layout,
    LazyFrameInput,
    MetadataSpec,
    ParseOptions,
    PrefixColumnsRule,
    SourceFormat,
    SystemColumnsInception,
)
from tabsdatak.tableframe._engine.constant.column.prefixes import (
    TD_VOLATILE_SYSTEM_COLUMN_PREFIX,
)

LANDING_SUFFIX = ".t"
METADATA_SUFFIX = ".m"
OVERFLOW_COLUMN = f"{TD_VOLATILE_SYSTEM_COLUMN_PREFIX}overflow"

KIND_COLUMN = "kind"
CONTENT_COLUMN = "content"


class MetadataKind(Enum):
    SCHEMA = "schema"
    LAYOUT = "layout"
    FORMAT = "format"
    TYPED = "typed"
    PARSING = "parsing"
    COLUMNS = "columns"
    RULES = "rules"
    INCEPTION = "inception"
    KNOWN = "known"


SERIALIZED_FORMATS = (SourceFormat.NDJSON,)


class StoredMetadataError(ValueError):
    pass


class ColumnsRuleError(ValueError):
    pass


SCALAR_TYPES: dict[str, type[pl.DataType]] = {
    dtype.__name__: dtype
    for dtype in (
        pl.Null,
        pl.Boolean,
        pl.Int8,
        pl.Int16,
        pl.Int32,
        pl.Int64,
        pl.Int128,
        pl.UInt8,
        pl.UInt16,
        pl.UInt32,
        pl.UInt64,
        pl.UInt128,
        pl.Float16,
        pl.Float32,
        pl.Float64,
        pl.String,
        pl.Binary,
        pl.Date,
        pl.Time,
    )
}


def encode_dtype(dtype: pl.DataType | type[pl.DataType]) -> Any:
    if isinstance(dtype, type):
        dtype = dtype()
    if isinstance(dtype, pl.Struct):
        return {
            "Struct": {field.name: encode_dtype(field.dtype) for field in dtype.fields}
        }
    if isinstance(dtype, pl.List):
        return {"List": encode_dtype(dtype.inner)}
    if isinstance(dtype, pl.Array):
        return {
            "Array": {"inner": encode_dtype(dtype.inner), "shape": list(dtype.shape)}
        }
    if isinstance(dtype, pl.Datetime):
        return {
            "Datetime": {"time_unit": dtype.time_unit, "time_zone": dtype.time_zone},
        }
    if isinstance(dtype, pl.Duration):
        return {"Duration": {"time_unit": dtype.time_unit}}
    if isinstance(dtype, pl.Decimal):
        return {"Decimal": {"precision": dtype.precision, "scale": dtype.scale}}
    if isinstance(dtype, pl.Enum):
        return {"Enum": dtype.categories.to_list()}
    name = type(dtype).__name__
    if SCALAR_TYPES.get(name) is type(dtype):
        return name
    raise StoredMetadataError(f"The type {dtype} cannot be stored")


def decode_dtype(encoded: Any) -> pl.DataType:
    if isinstance(encoded, str) and encoded in SCALAR_TYPES:
        return SCALAR_TYPES[encoded]()
    if isinstance(encoded, dict) and len(encoded) == 1:
        [(name, content)] = encoded.items()
        if name == "Struct":
            return pl.Struct({
                field: decode_dtype(dtype) for field, dtype in content.items()
            })
        if name == "List":
            return pl.List(decode_dtype(content))
        if name == "Array":
            return pl.Array(decode_dtype(content["inner"]), tuple(content["shape"]))
        if name == "Datetime":
            return pl.Datetime(**content)
        if name == "Duration":
            return pl.Duration(**content)
        if name == "Decimal":
            return pl.Decimal(**content)
        if name == "Enum":
            return pl.Enum(content)
    raise StoredMetadataError(f"The stored type {encoded!r} is unknown")


StoredType = Annotated[
    pl.DataType,
    BeforeValidator(decode_dtype),
    PlainSerializer(encode_dtype),
]

StoredRule = Annotated[
    DropColumnsRule | PrefixColumnsRule,
    Field(discriminator="rule"),
]

ADAPTERS: dict[MetadataKind, TypeAdapter] = {
    MetadataKind.SCHEMA: TypeAdapter(
        dict[str, StoredType],
        config=ConfigDict(arbitrary_types_allowed=True),
    ),
    MetadataKind.LAYOUT: TypeAdapter(Layout),
    MetadataKind.FORMAT: TypeAdapter(SourceFormat),
    MetadataKind.TYPED: TypeAdapter(StrictBool),
    MetadataKind.COLUMNS: TypeAdapter(MetadataSpec),
    MetadataKind.RULES: TypeAdapter(tuple[StoredRule, ...]),
    MetadataKind.INCEPTION: TypeAdapter(SystemColumnsInception),
    MetadataKind.KNOWN: TypeAdapter(StrictBool),
}


@cache
def parsing_adapter(options: type[ParseOptions]) -> TypeAdapter:
    return TypeAdapter(options)


class StoredMetadata:
    @staticmethod
    def of(metadata: FrameMetadata) -> pl.DataFrame:
        entries: list[tuple[MetadataKind, bytes]] = []

        def add(kind: MetadataKind, value: Any, adapter: TypeAdapter) -> None:
            try:
                entries.append((kind, adapter.dump_json(value)))
            except PydanticSerializationError as error:
                raise StoredMetadataError(str(error)) from error

        if metadata.schema is not None:
            add(
                MetadataKind.SCHEMA,
                dict(metadata.schema),
                ADAPTERS[MetadataKind.SCHEMA],
            )
        add(MetadataKind.LAYOUT, metadata.layout, ADAPTERS[MetadataKind.LAYOUT])
        if metadata.format is not None:
            add(MetadataKind.FORMAT, metadata.format, ADAPTERS[MetadataKind.FORMAT])
        add(MetadataKind.TYPED, metadata.typed, ADAPTERS[MetadataKind.TYPED])
        options = parse_options(metadata)
        if options is not None:
            add(MetadataKind.PARSING, options, parsing_adapter(type(options)))
        if metadata.columns is not None:
            add(MetadataKind.COLUMNS, metadata.columns, ADAPTERS[MetadataKind.COLUMNS])
        if metadata.rules:
            add(
                MetadataKind.RULES,
                metadata.rules,
                ADAPTERS[MetadataKind.RULES],
            )
        add(
            MetadataKind.INCEPTION,
            metadata.inception,
            ADAPTERS[MetadataKind.INCEPTION],
        )
        add(MetadataKind.KNOWN, metadata.known, ADAPTERS[MetadataKind.KNOWN])
        return pl.DataFrame(
            {
                KIND_COLUMN: [kind.value for kind, _ in entries],
                CONTENT_COLUMN: [content.decode() for _, content in entries],
            },
            schema={KIND_COLUMN: pl.String, CONTENT_COLUMN: pl.String},
        )

    @staticmethod
    def read(stored: pl.DataFrame) -> FrameMetadata:
        try:
            contents = {
                MetadataKind(kind): content
                for kind, content in stored.select(
                    KIND_COLUMN, CONTENT_COLUMN
                ).iter_rows()
            }

            def load(kind: MetadataKind, default: Any = None) -> Any:
                if kind not in contents:
                    return default
                return ADAPTERS[kind].validate_json(contents[kind])

            schema = load(MetadataKind.SCHEMA)
            source_format = load(MetadataKind.FORMAT)
            parsing = contents.get(MetadataKind.PARSING)
            if parsing is not None and source_format is None:
                raise ValueError("parse options are stored without a format")
            return FrameMetadata(
                schema=None if schema is None else pl.Schema(schema),
                layout=load(MetadataKind.LAYOUT, Layout.COLUMNAR),
                format=source_format,
                typed=load(MetadataKind.TYPED, True),
                parsing=None
                if parsing is None
                else parsing_adapter(source_format.parse_options_class).validate_json(
                    parsing
                ),
                columns=load(MetadataKind.COLUMNS),
                rules=load(MetadataKind.RULES, ()),
                inception=load(
                    MetadataKind.INCEPTION, SystemColumnsInception.CREATE_ALL
                ),
                known=load(MetadataKind.KNOWN, True),
            )
        except (TypeError, ValueError) as error:
            raise StoredMetadataError(
                f"The stored metadata is unreadable: {error}",
            ) from error


def mismatch(actual: pl.Schema, metadata: FrameMetadata) -> str | None:
    if metadata.layout is Layout.SERIALIZED:
        if metadata.format not in SERIALIZED_FORMATS:
            return f"serialized {metadata.format.name} rows cannot be split when served"
        if len(actual) != 1 or actual.dtypes() != [pl.String]:
            return (
                f"serialized data lands as one String column, but the data has "
                f"{dict(actual)}"
            )
        if metadata.schema is None:
            return "serialized data is served with a schema, but there is none"
        return None
    if metadata.schema is None:
        return None
    if list(actual) != landed_columns(actual, metadata.schema):
        return (
            f"the schema names columns {list(metadata.schema)} but the data has "
            f"{list(actual)}"
        )
    return None


def landed_columns(actual: pl.Schema, schema: pl.Schema) -> list[str]:
    header, extras = split_overflow(actual, schema)
    if not extras and OVERFLOW_COLUMN not in actual:
        return header
    if list(schema) != header + extras:
        return list(schema)
    return [*header, OVERFLOW_COLUMN]


def split_overflow(actual: pl.Schema, schema: pl.Schema) -> tuple[list[str], list[str]]:
    if OVERFLOW_COLUMN not in actual:
        return list(schema), []
    header = [name for name in schema if name in actual]
    extras = [name for name in schema if name not in actual]
    return header, extras


def parse_options(metadata: FrameMetadata) -> ParseOptions | None:
    if metadata.parsing is not None or metadata.format is None:
        return metadata.parsing
    return metadata.format.parse_options_class()


def apply_columns_rules(
    frame: pl.LazyFrame, rules: Sequence[ColumnsRule]
) -> pl.LazyFrame:
    if not rules:
        return frame
    columns = [(name, name) for name in frame.collect_schema().names()]
    for position, rule in enumerate(rules):
        # noinspection PyProtectedMember
        renamed = [
            (source, served)
            for source, name in columns
            if (served := rule._rename(name)) is not None
        ]
        seen: dict[str, str] = {}
        for source, served in renamed:
            if served in seen:
                raise ColumnsRuleError(
                    f"Columns rule {position} {rule!r} names both '{seen[served]}' "
                    f"and '{source}' '{served}'"
                )
            seen[served] = source
        columns = renamed
    return frame.select(pl.col(source).alias(served) for source, served in columns)


def serve(frame: pl.LazyFrame, metadata: FrameMetadata) -> pl.LazyFrame:
    schema = metadata.schema
    if schema is None:
        return frame
    actual = frame.collect_schema()
    if metadata.layout is Layout.SERIALIZED:
        [line] = actual.names()
        return frame.select(
            pl.col(line).str.json_decode(pl.Struct(schema)).struct.unnest(),
        )
    options = parse_options(metadata)
    decimal_comma = isinstance(options, CsvParseOptions) and options.decimal_comma
    header, extras = split_overflow(actual, schema)
    return frame.select(
        *(
            pl.col(name)
            if actual[name] == schema[name]
            else parse(name, schema[name], decimal_comma=decimal_comma)
            if actual[name] == pl.String
            else pl.col(name).cast(schema[name], strict=True)
            for name in header
        ),
        *(
            parse(
                name,
                schema[name],
                decimal_comma=decimal_comma,
                text=pl.col(OVERFLOW_COLUMN).list.get(position, null_on_oob=True),
            )
            for position, name in enumerate(extras)
        ),
    )


@dataclass(frozen=True)
class LandedPair:
    data: str
    metadata: str | None

    @classmethod
    def of(cls, name: str) -> LandedPair:
        if name.endswith(LANDING_SUFFIX):
            return cls(name, f"{name.removesuffix(LANDING_SUFFIX)}{METADATA_SUFFIX}")
        return cls(name, None)

    @property
    def names(self) -> list[str]:
        if self.metadata is None:
            return [self.data]
        return [self.data, self.metadata]


@dataclass(frozen=True)
class LandedTable:
    data: FrameLocator
    metadata: FrameLocator

    def read_data(self) -> pl.LazyFrame:
        return self.data.scan()

    def read_metadata(self) -> FrameMetadata:
        return StoredMetadata.read(self.metadata.scan().collect())

    def scan(self) -> tuple[pl.LazyFrame, FrameMetadata]:
        metadata = self.read_metadata()
        return serve(self.read_data(), metadata), metadata

    def input(self) -> LazyFrameInput:
        return LazyFrameInput(self.read_data(), metadata=self.read_metadata())


def parse(
    name: str,
    dtype: pl.DataType,
    *,
    decimal_comma: bool = False,
    text: pl.Expr | None = None,
) -> pl.Expr:
    text = pl.col(name) if text is None else text
    if dtype == pl.String:
        return text.alias(name)
    if dtype == pl.Boolean:
        parsed = text.str.to_lowercase().replace_strict(
            {"true": True, "false": False},
            return_dtype=pl.Boolean,
        )
    elif dtype == pl.Date:
        parsed = text.str.to_date(strict=True)
    elif isinstance(dtype, pl.Datetime):
        parsed = text.str.to_datetime(
            time_unit=dtype.time_unit,
            time_zone=dtype.time_zone,
            strict=True,
        )
    elif dtype == pl.Time:
        parsed = text.str.to_time(strict=True)
    elif decimal_comma and dtype.is_float():
        parsed = text.str.replace(",", ".", literal=True).cast(dtype, strict=True)
    else:
        parsed = text.cast(dtype, strict=True)
    return parsed.alias(name)
