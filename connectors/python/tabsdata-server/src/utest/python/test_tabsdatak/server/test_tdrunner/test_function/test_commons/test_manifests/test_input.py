#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone

import pytest
import yaml

from tabsdatak.server._tdrunner.function._commons.document.message.request import (
    Location,
)
from tabsdatak.server._tdrunner.function._commons.manifests.input import (
    InputEntry,
    InputManifest,
    InputRecord,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]

TRIGGERED_ON = 1780000000100


def stored(name: str) -> Location:
    return Location(uri=f"file:///{name}", env_prefix="ROOT")


VERSIONED = InputRecord(
    location=stored("a.parquet"),
    input_idx=0,
    version_pos=0,
    execution_id="E",
    transaction_id="T",
    physical_table_data_version_id="V",
    logical_table_data_version_id="L",
    created_logical_table_data_version_id="C",
    triggered_on=TRIGGERED_ON,
)


def test_write_produces_the_inputs_document(tmp_path):
    path = tmp_path / "inputs.yaml"
    InputManifest(
        inputs=(
            InputEntry(
                name="a",
                table_pos=0,
                tables=(
                    InputRecord(location=stored("a.parquet"), input_idx=3),
                    InputRecord(),
                ),
            ),
            InputEntry(name="b", table_pos=1, is_empty=True),
        )
    ).write(path)
    assert yaml.safe_load(path.read_text()) == {
        "inputs": [
            {
                "name": "a",
                "table_pos": 0,
                "is_empty": False,
                "tables": [
                    {
                        "location": {"uri": "file:///a.parquet", "env_prefix": "ROOT"},
                        "metadata_location": None,
                        "input_idx": 3,
                        "version_pos": -1,
                        "execution_id": None,
                        "transaction_id": None,
                        "physical_table_data_version_id": None,
                        "logical_table_data_version_id": None,
                        "created_logical_table_data_version_id": None,
                        "triggered_on": None,
                    },
                    {
                        "location": None,
                        "metadata_location": None,
                        "input_idx": None,
                        "version_pos": -1,
                        "execution_id": None,
                        "transaction_id": None,
                        "physical_table_data_version_id": None,
                        "logical_table_data_version_id": None,
                        "created_logical_table_data_version_id": None,
                        "triggered_on": None,
                    },
                ],
            },
            {"name": "b", "table_pos": 1, "is_empty": True, "tables": []},
        ]
    }


def test_load_keeps_several_records_in_order(tmp_path):
    manifest = InputManifest(
        inputs=(
            InputEntry(
                name="a",
                table_pos=0,
                tables=(
                    InputRecord(location=stored("b.parquet"), version_pos=0),
                    InputRecord(location=stored("c.parquet"), version_pos=1),
                ),
            ),
        )
    )
    path = tmp_path / "inputs.yaml"
    manifest.write(path)
    assert InputManifest.load(path) == manifest


def test_load_gives_optional_keys_their_defaults(tmp_path):
    path = tmp_path / "inputs.yaml"
    path.write_text(
        "inputs: [{name: a, table_pos: 0, tables: "
        "[{location: {uri: 'file:///a.parquet', env_prefix: ROOT}}]}]\n"
    )
    assert InputManifest.load(path).inputs == (
        InputEntry(
            name="a", table_pos=0, tables=(InputRecord(location=stored("a.parquet")),)
        ),
    )


def test_version_of_a_versioned_record():
    version = VERSIONED.version()
    assert (version.execution, version.transaction, version.version) == (
        "E",
        "T",
        "V",
    )
    assert (version.logical, version.created) == ("L", "C")
    assert version.timestamp == datetime.fromtimestamp(
        TRIGGERED_ON / 1000, tz=timezone.utc
    )


@pytest.mark.parametrize(
    "field",
    [
        "execution_id",
        "transaction_id",
        "physical_table_data_version_id",
        "triggered_on",
    ],
)
def test_version_needs_every_version_field(field):
    assert replace(VERSIONED, **{field: None}).version() is None


@pytest.mark.parametrize(
    "field",
    ["logical_table_data_version_id", "created_logical_table_data_version_id"],
)
def test_version_leaves_a_missing_logical_version_unknown(field):
    version = replace(VERSIONED, **{field: None}).version()
    assert version is not None
    assert None in (version.logical, version.created)


def test_a_request_table_carries_the_version_that_created_its_data():
    from tabsdatak.server._tdrunner.function._commons.document.message.request import (
        InputTable,
    )

    table = InputTable.model_validate({
        "collection_id": 1,
        "collection": "c",
        "table_id": "T-1",
        "table": "t",
        "table_version_id": "TV-1",
        "execution_id": "E",
        "transaction_id": "T",
        "triggered_on": TRIGGERED_ON,
        "logical_table_data_version_id": "L2",
        "created_logical_table_data_version_id": "L1",
        "physical_table_data_version_id": "P2",
        "location": {"uri": "file:///a.parquet", "env_prefix": "ROOT"},
        "input_idx": 0,
        "table_pos": 0,
        "version_pos": 1,
    })
    version = InputRecord.of(table).version()
    assert (version.version, version.logical, version.created) == ("P2", "L2", "L1")
