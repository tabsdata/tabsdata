#
# Copyright 2025 Tabsdata Inc.
#

import importlib
import importlib.util
import os
import os.path
import sys
import tarfile
from pathlib import Path
from types import ModuleType


# noinspection DuplicatedCode
def load(module_name) -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        module_name,
        os.path.join(
            os.getenv("MAKE_LIBRARIES_PATH"),
            f"{module_name}.py",
        ),
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


logger = load("log").get_logger()


EXCLUDED_FOLDERS = frozenset({"targetk"})
EXCLUDED_PATHS = frozenset({Path("target") / "docker"})
VERSION_FILE = Path("assets") / "manifest" / "VERSION"


def read_version(root: Path) -> str:
    return (root / VERSION_FILE).read_text(encoding="utf-8").strip()


def wheel_version(wheel: Path) -> str | None:
    parts = wheel.name.split("-")
    return parts[1] if len(parts) >= 5 else None


def wheels(root: Path):
    version = read_version(root)
    selected: dict[str, Path] = {}
    for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
        relative = Path(dirpath).relative_to(root)
        dirnames[:] = sorted(
            dirname
            for dirname in dirnames
            if dirname not in EXCLUDED_FOLDERS
            and relative / dirname not in EXCLUDED_PATHS
        )
        filenames.sort()
        for filename in filenames:
            if not (filename.startswith("tabsdata") and filename.endswith(".whl")):
                continue
            wheel = Path(dirpath) / filename
            if wheel_version(wheel) != version:
                logger.warning(f"🙈 Skipping wheel {wheel}: not version {version}")
                continue
            previous = selected.get(filename)
            if previous is None:
                selected[filename] = wheel
            elif previous.resolve() != wheel.resolve():
                logger.error(
                    f"⭕️ Two wheels named {filename}: {previous} and {wheel}."
                    " Remove the stale one and run again."
                )
                sys.exit(1)
    yield from selected.values()


def main(wheel_profile: str, wheel_flavour: str):
    tabsdata_source_folder = Path(".").resolve()
    tabsdata_ag_source_folder = Path("../tabsdata-ag").resolve()
    target_folder = Path("./target/wheels").resolve()
    target_folder.mkdir(parents=True, exist_ok=True)
    cross_target = os.getenv("TD_CROSS_TARGET", "").strip()
    archive_suffix = f"-{cross_target}" if cross_target else ""
    target_archive = os.path.join(
        target_folder,
        f"tabsdata-{wheel_profile}-{wheel_flavour}{archive_suffix}.tar.gz",
    )
    with tarfile.open(target_archive, "w:gz", dereference=True) as tar:
        for wheel in wheels(tabsdata_source_folder):
            logger.info(
                f"🧲 Adding wheel from tabsdata: 🎡 {wheel} to archive 📦"
                f" {target_archive}"
            )
            tar.add(wheel, arcname=wheel.name)
        if (
            tabsdata_ag_source_folder.exists()
            and tabsdata_ag_source_folder != tabsdata_source_folder
        ):
            for wheel in wheels(tabsdata_ag_source_folder):
                logger.info(
                    f"🧲 Adding wheel from tabsdata agent: 🎡 {wheel} to archive 📦"
                    f" {target_archive}"
                )
                tar.add(wheel, arcname=wheel.name)
    logger.info(
        f"Created file {target_archive} with wheels from {tabsdata_source_folder}"
    )


if __name__ == "__main__":
    if len(sys.argv) > 1:
        profile = sys.argv[1]
    else:
        logger.error("⭕️ Error: No profile provided", file=sys.stderr)
        sys.exit(1)

    if len(sys.argv) > 2:
        flavour = sys.argv[2]
    else:
        logger.error("⭕️ Error: No flavour provided", file=sys.stderr)
        sys.exit(1)

    main(profile, flavour)
