#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import pytest

from tabsdatak.conn.localfile import LocalFileSrcConn, _explorer
from tabsdatak.conn.localfile._explorer import LocalFileExplorer

pytestmark = pytest.mark.localfile


def test_metadata_reads_each_file_schema(tmp_path):
    (tmp_path / "invoices.csv").write_text("invoice_id,customer_email,amount_due\n1,a@x.com,120.5\n")
    (tmp_path / "events").mkdir()
    (tmp_path / "events" / "e.ndjson").write_text('{"id": 1, "kind": "open"}\n')
    (tmp_path / "readme.md").write_text("# notes\n")
    conn = LocalFileSrcConn(base_path=str(tmp_path))
    explorer = LocalFileExplorer()

    entities = {e.file.pattern: e for e in explorer.metadata(conn)}

    assert entities["invoices.csv"].field_names() == ["invoice_id", "customer_email", "amount_due"]
    assert entities["e.ndjson"].field_names() == ["id", "kind"]
    assert entities["readme.md"].field_names() == []
    assert entities["invoices.csv"].to_dict()["columns"][2] == {"name": "amount_due", "type": "float"}


@pytest.mark.parametrize("missing", ["absent", "file"])
def test_a_base_path_that_is_no_directory_fails_the_check_and_the_read(
    tmp_path, missing
):
    base = tmp_path / "base"
    if missing == "file":
        base.write_text("id\n1\n", encoding="utf-8")
    conn = LocalFileSrcConn(base_path=str(base))
    explorer = LocalFileExplorer()

    for call in (lambda: explorer.check_connect(conn), lambda: explorer.metadata(conn)):
        with pytest.raises(NotADirectoryError, match="base_path is not a directory"):
            call()


def test_an_empty_base_path_reads_as_no_entities(tmp_path):
    assert LocalFileExplorer().metadata(LocalFileSrcConn(base_path=str(tmp_path))) == []


def test_a_base_path_the_walk_cannot_list_fails_the_read(tmp_path, monkeypatch):
    base = str(tmp_path)

    def unlistable(path):
        raise PermissionError(13, "Permission denied", path)

    monkeypatch.setattr(_explorer.os, "scandir", unlistable)

    with pytest.raises(PermissionError):
        LocalFileExplorer().metadata(LocalFileSrcConn(base_path=base))
