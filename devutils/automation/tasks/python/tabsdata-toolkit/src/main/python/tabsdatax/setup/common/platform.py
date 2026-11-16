#
#  Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import logging
import os
import platform
from sysconfig import get_path

from tabsdatax.setup.common.config import (
    TABSDATA_GLIBC_FLOOR,
    get_build_profile,
    get_td_target,
)

logger = logging.getLogger(__name__)

DEFAULT_GLIBC_FLOOR = "2.28"


def check_cpython() -> None:
    if platform.python_implementation() != "CPython":
        raise RuntimeError(
            "The Tabsdata package requires CPython to function correctly."
        )


# PEP-600: Future manylinux Platform Tags
#     https://peps.python.org/pep-0600/
#
def get_platname() -> str:
    td_target = get_td_target()
    if td_target:
        return get_target_platname(td_target)
    return get_host_platname()


def get_host_platname() -> str:
    system = platform.system()
    architecture = platform.machine().lower()
    if system == "Linux":
        return get_linux_platname(architecture)
    elif system == "Darwin":
        return get_macos_platname(architecture)
    else:
        return get_windows_platname(architecture)


def get_target_platname(td_target: str) -> str:
    architecture = td_target.split("-", 1)[0].lower()
    if "-linux-" in td_target:
        return get_linux_platname(architecture)
    elif td_target.endswith("-apple-darwin"):
        return get_macos_platname(architecture)
    elif "-windows-" in td_target:
        return get_windows_platname(architecture)
    else:
        raise ValueError(
            f"Unsupported tabsdata target for a wheel platform tag: '{td_target}'"
        )


def get_linux_platname(architecture: str) -> str:
    floor = os.getenv(TABSDATA_GLIBC_FLOOR, DEFAULT_GLIBC_FLOOR)
    manylinux = f"manylinux_{floor.replace('.', '_')}"
    if architecture in ["x86_64", "amd64"]:
        return f"{manylinux}_x86_64"
    elif architecture in ["aarch64", "arm64"]:
        return f"{manylinux}_aarch64"
    else:
        return normalize_platname(f"{manylinux}_{architecture}")


def get_macos_platname(architecture: str) -> str:
    if architecture in ["aarch64", "arm64"]:
        return "macosx_11_0_arm64"
    elif architecture == "x86_64":
        return "macosx_10_15_x86_64"
    else:
        return normalize_platname(f"macosx_11_0_{architecture}")


def get_windows_platname(architecture: str) -> str:
    if architecture in ["x86_64", "amd64"]:
        return "win_amd64"
    elif architecture in ["aarch64", "arm64"]:
        return "win_arm64"
    else:
        return normalize_platname(f"win_{architecture}")


def normalize_platname(platname: str) -> str:
    return platname.replace("-", "_").replace(".", "_")


def get_python_binaries_folder() -> str:
    return os.path.basename(get_path("scripts"))


def next_minor_version(version: str) -> str:
    major, minor = version.split(".")[:2]
    return f"{major}.{int(minor) + 1}"


def get_python_tags(
    base: str,
    path: str,
    setup: str,
) -> tuple[str, str, str, str]:
    tags: dict = {}

    def check_for_spec_py(base_path: str) -> str | None:
        spec_path = os.path.join(base_path, path)
        return spec_path if os.path.isfile(spec_path) else None

    spec_py = check_for_spec_py(base)

    if not spec_py:
        root = os.path.dirname(os.path.dirname(setup))
        if os.path.basename(root) == "local_packages":
            for entry in os.listdir(root):
                entry_path = os.path.join(root, entry)
                if os.path.isdir(entry_path):
                    candidate = check_for_spec_py(entry_path)
                    if candidate:
                        spec_py = candidate
                        break

    if not spec_py:
        raise FileNotFoundError(
            f"Could not locate '{path}' in any of the expected locations: {base}."
        )

    with open(spec_py) as f:
        exec(f.read(), tags)

    return (
        tags["MIN_PYTHON_VERSION"],
        tags["PYTHON_IMPLEMENTATION"],
        tags["MIN_PYTHON_ABI"],
        tags["EXACT_PYTHON_VERSION"],
    )


def get_target_release_folder() -> str:
    profile = get_build_profile()
    td_target = get_td_target()

    if td_target is None:
        td_target = os.getenv("td-target", "")

    return os.path.join("target", td_target, profile)


def get_cross_target() -> str:
    return os.getenv("TD_CROSS_TARGET", "").strip()


def get_km_dist_subpath(km_subpath: str) -> str:
    cross_target = get_cross_target()
    if not cross_target:
        return km_subpath
    parent, name = os.path.split(os.path.normpath(km_subpath))
    return os.path.join(parent, cross_target, name)


KM_PROJECT_PRIMARY_NAME = "tabsdata-km"
KM_PROJECT_ALTERNATE_NAME = "tabsdata-kminus"


def resolve_km_project_relative(root: str = "") -> str | None:
    for name in (KM_PROJECT_PRIMARY_NAME, KM_PROJECT_ALTERNATE_NAME):
        candidate = os.path.join(root, "..", name)
        if os.path.isdir(candidate):
            return candidate
    return None
