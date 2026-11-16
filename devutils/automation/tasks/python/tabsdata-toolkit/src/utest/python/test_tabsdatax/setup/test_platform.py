#
# Copyright 2026 Tabsdata Inc.
#

import os

import pytest

from tabsdatax.setup.common.platform import (
    get_km_dist_subpath,
    get_platname,
    get_target_platname,
)


@pytest.mark.parametrize(
    ("td_target", "platname"),
    [
        ("x86_64-unknown-linux-gnu", "manylinux_2_28_x86_64"),
        ("aarch64-unknown-linux-gnu", "manylinux_2_28_aarch64"),
        ("x86_64-apple-darwin", "macosx_10_15_x86_64"),
        ("aarch64-apple-darwin", "macosx_11_0_arm64"),
        ("x86_64-pc-windows-msvc", "win_amd64"),
        ("aarch64-pc-windows-msvc", "win_arm64"),
    ],
)
def test_a_target_gets_the_platform_tag_of_the_target(td_target, platname, monkeypatch):
    monkeypatch.delenv("TABSDATA_GLIBC_FLOOR", raising=False)
    assert get_target_platname(td_target) == platname


def test_the_glibc_floor_sets_the_manylinux_tag_of_a_linux_target(monkeypatch):
    monkeypatch.setenv("TABSDATA_GLIBC_FLOOR", "2.34")
    assert get_target_platname("x86_64-unknown-linux-gnu") == "manylinux_2_34_x86_64"


def test_an_unknown_target_is_refused():
    with pytest.raises(ValueError, match="wasm32-unknown-unknown"):
        get_target_platname("wasm32-unknown-unknown")


def test_a_cross_build_tags_its_wheels_for_the_target_not_the_host(monkeypatch):
    monkeypatch.delenv("TABSDATA_GLIBC_FLOOR", raising=False)
    monkeypatch.delenv("TD_TARGET", raising=False)
    monkeypatch.setenv("td-target", "x86_64-unknown-linux-gnu")
    assert get_platname() == "manylinux_2_28_x86_64"


def test_a_host_build_reads_km_binaries_from_the_shared_dist(monkeypatch):
    monkeypatch.delenv("TD_CROSS_TARGET", raising=False)
    assert get_km_dist_subpath("target/dist") == "target/dist"


def test_a_cross_build_reads_km_binaries_from_the_dist_of_its_target(monkeypatch):
    monkeypatch.setenv("TD_CROSS_TARGET", "x86_64-unknown-linux-gnu")
    assert get_km_dist_subpath("target/dist") == os.path.join(
        "target", "x86_64-unknown-linux-gnu", "dist"
    )
