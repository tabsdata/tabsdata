#
# Copyright 2025 Tabsdata Inc.
#

import argparse
import csv
import importlib
import importlib.util
import io
import json
import os
import subprocess
import sys
from types import ModuleType

from tabulate import tabulate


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
sys.stdout.reconfigure(encoding="utf-8")

TARGET_DIR = os.path.join(".", "target", "audit")


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Lists the licenses of the rust crates a project depends on, and writes "
            "them as a report in the audit folder of the project."
        )
    )
    parser.add_argument(
        "--project",
        action="append",
        required=False,
        default=None,
        help=(
            "Folder to scan for Cargo.toml manifests. Can be repeated to aggregate "
            "several independent cargo projects into a single report. Defaults to the "
            "current folder."
        ),
    )
    parser.add_argument(
        "--name",
        required=False,
        default="",
        help=(
            "Suffix for the report file, so that independent projects do not overwrite "
            "each other. With 'km', the report is 'licenses_km_rs.txt'."
        ),
    )
    return parser.parse_args()


arguments = parse_arguments()

SUFFIX = f"_{arguments.name}" if arguments.name else ""
TARGET_FILE = os.path.join(TARGET_DIR, f"licenses{SUFFIX}_rs.txt")
TARGET_CSV = os.path.join(TARGET_DIR, f"licenses{SUFFIX}_rs.csv")
PROJECTS = arguments.project or ["."]

# fmt: off
# noinspection DuplicatedCode
normalized_licenses = {
    "": "Unspecified License",                                                                                                                                                                 # noqa: E231,E241,E501
    "(Apache-2.0 OR ISC OR MIT) AND (Apache-2.0 OR ISC OR MIT-0) AND (Apache-2.0 OR ISC) AND Apache-2.0 AND BSD-3-Clause AND ISC AND MIT":                                                     # noqa: E231,E241,E501
        "Apache License Version 2.0 or Internet Systems Consortium License or MIT License, and "                                                                                               # noqa: E231,E241,E501
        "Apache License Version 2.0 or Internet Systems Consortium License or MIT No Attribution License, and "                                                                                # noqa: E231,E241,E501
        "Apache License Version 2.0 or Internet Systems Consortium License, and "                                                                                                              # noqa: E231,E241,E501
        "Apache License Version 2.0, and BSD Revised License (BSD-3-Clause), and "                                                                                                             # noqa: E231,E241,E501
        "Internet Systems Consortium License, and MIT License",                                                                                                                                # noqa: E231,E241,E501
    "(Apache-2.0 OR ISC) AND ISC AND OpenSSL": "Apache License Version 2.0 or Internet Systems Consortium License, and Internet Systems Consortium License, and OpenSSL License",              # noqa: E231,E241,E501
    "(Apache-2.0 OR ISC) AND ISC": "Apache License Version 2.0 or Internet Systems Consortium License, and Internet Systems Consortium License",                                               # noqa: E231,E241,E501
    "(Apache-2.0 OR MIT) AND BSD-3-Clause": "Apache License Version 2.0 or MIT License, and BSD Revised License (BSD-3-Clause)",                                                               # noqa: E231,E241,E501
    "(Apache-2.0 OR MIT) AND PostgreSQL": "Apache License Version 2.0 or MIT License, and PostgreSQL License",                                                                                 # noqa: E231,E241,E501
    "(Apache-2.0 OR MIT) AND Unicode-3.0": "Apache License Version 2.0 or MIT License, and Unicode License Version 3.0",                                                                       # noqa: E231,E241,E501
    "(Apache-2.0 OR MIT) AND Unicode-DFS-2016": "Apache License Version 2.0 or MIT License, and Unicode Data Files and Software 2016",                                                         # noqa: E231,E241,E501
    "(MIT OR Apache-2.0)": "MIT License or Apache License Version 2.0",                                                                                                                        # noqa: E231,E241,E501
    "(MIT OR Apache-2.0) AND Unicode-3.0": "MIT License or Apache License Version 2.0, and Unicode License Version 3.0",                                                                       # noqa: E231,E241,E501
    "(MIT OR CC0-1.0)": "MIT License, and Creative Commons Zero Version 1.0 Universal",                                                                                                        # noqa: E231,E241,E501
    "0BSD OR Apache-2.0 OR MIT": "BSD Zero-Clause License or Apache License Version 2.0 or MIT License",                                                                                       # noqa: E231,E241,E501
    "0BSD;; BSD-3-CLAUSE;; CC0-1.0;; MIT;; ZLIB": "BSD Zero-Clause License or BSD Revised License (BSD-3-Clause) or Creative Commons Zero Version 1.0 Universal or MIT License",               # noqa: E231,E241,E501
    "0BSD": "BSD Zero-Clause License",                                                                                                                                                         # noqa: E231,E241,E501
    "3-CLAUSE BSD LICENSE": "BSD Revised License (BSD-3-Clause)",                                                                                                                              # noqa: E231,E241,E501
    "APACHE 2": "Apache License Version 2.0",                                                                                                                                                  # noqa: E231,E241,E501
    "APACHE 2.0": "Apache License Version 2.0",                                                                                                                                                # noqa: E231,E241,E501
    "APACHE 2.0 LICENSE": "Apache License Version 2.0",                                                                                                                                        # noqa: E231,E241,E501
    "APACHE LICENSE 2.0": "Apache License Version 2.0",                                                                                                                                        # noqa: E231,E241,E501
    "APACHE LICENSE_ VERSION 2.0": "Apache License Version 2.0",                                                                                                                               # noqa: E231,E241,E501
    "APACHE SOFTWARE LICENSE V2": "Apache License Version 2.0",                                                                                                                                # noqa: E231,E241,E501
    "APACHE SOFTWARE LICENSE;; BSD LICENSE": "Apache License Version 2.0 or BSD License",                                                                                                      # noqa: E231,E241,E501
    "APACHE SOFTWARE LICENSE;; MIT LICENSE;; MOZILLA PUBLIC LICENSE 2.0 _MPL 2.0_": "Apache License Version 2.0 or MIT License or Mozilla Public License Version 2.0",                         # noqa: E231,E241,E501
    "APACHE SOFTWARE LICENSE;; MIT LICENSE": "Apache License Version 2.0 or MIT License",                                                                                                      # noqa: E231,E241,E501
    "APACHE SOFTWARE LICENSE": "Apache License Version 2.0",                                                                                                                                   # noqa: E231,E241,E501
    "Apache-2.0 AND ISC": "Apache License Version 2.0, and Internet Systems Consortium License",                                                                                               # noqa: E231,E241,E501
    "Apache-2.0 AND MIT": "Apache License Version 2.0, and MIT License",                                                                                                                       # noqa: E231,E241,E501
    "Apache-2.0 OR Apache-2.0 WITH LLVM-exception OR CC0-1.0": "Apache License Version 2.0 or Apache License Version 2.0 with LLVM Exception or Creative Commons Zero Version 1.0 Universal",  # noqa: E231,E241,E501
    "Apache-2.0 OR Apache-2.0 WITH LLVM-exception OR MIT": "Apache License Version 2.0 or Apache License Version 2.0 with LLVM Exception or MIT License",                                      # noqa: E231,E241,E501
    "Apache-2.0 OR BSD-2-Clause OR MIT": "Apache License Version 2.0 or BSD Simplified License (BSD-2-Clause) or MIT License",                                                                 # noqa: E231,E241,E501
    "Apache-2.0 OR BSD-2-Clause": "Apache License Version 2.0 or BSD Simplified License (BSD-2-Clause)",                                                                                       # noqa: E231,E241,E501
    "Apache-2.0 OR BSD-3-Clause": "Apache License Version 2.0 or BSD Revised License (BSD-3-Clause)",                                                                                          # noqa: E231,E241,E501
    "Apache-2.0 OR BSL-1.0 OR MIT": "Apache License Version 2.0 or Boost Software License Version 1.0 or MIT License",                                                                         # noqa: E231,E241,E501
    "Apache-2.0 OR BSL-1.0": "Apache License Version 2.0 or Boost Software License Version 1.0",                                                                                               # noqa: E231,E241,E501
    "Apache-2.0 OR CC0-1.0 OR MIT-0": "Apache License Version 2.0 or Creative Commons Zero Version 1.0 Universal or MIT No Attribution License",                                               # noqa: E231,E241,E501
    "Apache-2.0 OR GPL-2.0": "Apache License Version 2.0 or GNU General Public License Version 2.0",                                                                                           # noqa: E231,E241,E501
    "Apache-2.0 OR ISC OR MIT": "Apache License Version 2.0 or Internet Systems Consortium License or MIT License",                                                                            # noqa: E231,E241,E501
    "Apache-2.0 OR LGPL-2.1-or-later OR MIT": "Apache License Version 2.0 or GNU Lesser General Public License Version 2.1 or later or MIT License",                                           # noqa: E231,E241,E501
    "Apache-2.0 OR MIT OR Zlib": "Apache License Version 2.0 or MIT License or Zlib License",                                                                                                  # noqa: E231,E241,E501
    "Apache-2.0 OR MIT": "Apache License Version 2.0 or MIT License",                                                                                                                          # noqa: E231,E241,E501
    "Apache-2.0 WITH LLVM-exception": "Apache License Version 2.0 with LLVM Exception",                                                                                                        # noqa: E231,E241,E501
    "Apache-2.0;; Apache-2.0 WITH LLVM-exception;; BSD-2-Clause;; BSD-3-Clause;; BSL-1.0;; MIT": "Apache License Version 2.0 or Apache License Version 2.0 with LLVM Exception or "            # noqa: E231,E241,E501
        "BSD Simplified License (BSD-2-Clause) or BSD Revised License (BSD-3-Clause) or "                                                                                                      # noqa: E231,E241,E501
        "Boost Software License Version 1.0 or MIT License",                                                                                                                                   # noqa: E231,E241,E501
    "Apache-2.0;; Apache-2.0 WITH LLVM-exception;; BSD-2-Clause;; BSD-3-Clause;; BSL-1.0;; ISC;; MIT;; Zlib":                                                                                  # noqa: E231,E241,E501
        "Apache License Version 2.0 or Apache License Version 2.0 with LLVM Exception or "                                                                                                     # noqa: E231,E241,E501
        "BSD Simplified License (BSD-2-Clause) or BSD Revised License (BSD-3-Clause) or "                                                                                                      # noqa: E231,E241,E501
        "Boost Software License Version 1.0 or Internet Systems Consortium License or MIT License or "                                                                                         # noqa: E231,E241,E501
        "Zlib License",                                                                                                                                                                        # noqa: E231,E241,E501
    "APACHE-2.0;; BSD 3-CLAUSE": "Apache License Version 2.0 or BSD Revised License (BSD-3-Clause)",                                                                                           # noqa: E231,E241,E501
    "APACHE-2.0;; BSD-2-CLAUSE": "Apache License Version 2.0 or BSD Simplified License (BSD-2-Clause)",                                                                                        # noqa: E231,E241,E501
    "APACHE-2.0;; BSD-3-CLAUSE": "Apache License Version 2.0 or BSD Revised License (BSD-3-Clause)",                                                                                           # noqa: E231,E241,E501
    "APACHE-2.0;; CNRI-PYTHON": "Apache License Version 2.0 or Python Software Foundation License Version 2.0",                                                                                # noqa: E231,E241,E501
    "APACHE-2.0;; MIT": "Apache License Version 2.0 or MIT License",                                                                                                                           # noqa: E231,E241,E501
    "APACHE-2.0;; UPL-1.0": "Apache License Version 2.0 or Universal Permissive License Version 1.0",                                                                                          # noqa: E231,E241,E501
    "Apache-2.0": "Apache License Version 2.0",                                                                                                                                                # noqa: E231,E241,E501
    "APACHE-2.0": "Apache License Version 2.0",                                                                                                                                                # noqa: E231,E241,E501
    "Artistic-2.0 OR CC0-1.0": "Artistic License Version 2.0 or Creative Commons Zero Version 1.0 Universal",                                                                                  # noqa: E231,E241,E501
    "BlueOak-1.0.0": "Blue Oak Model License Version 1.0.0",                                                                                                                                   # noqa: E231,E241,E501
    "BSD 3-CLAUSE": "BSD Revised License (BSD-3-Clause)",                                                                                                                                      # noqa: E231,E241,E501
    "BSD LICENSE;; APACHE SOFTWARE LICENSE": "BSD Revised License (BSD-3-Clause) or Apache Software License Version 2.0",                                                                      # noqa: E231,E241,E501
    "BSD LICENSE;; PUBLIC DOMAIN": "BSD Revised License (BSD-3-Clause) or Public Domain",                                                                                                      # noqa: E231,E241,E501
    "BSD LICENSE": "BSD Revised License (BSD-3-Clause)",                                                                                                                                       # noqa: E231,E241,E501
    "BSD-2-Clause": "BSD Simplified License (BSD-2-Clause)",                                                                                                                                   # noqa: E231,E241,E501
    "BSD-2-CLAUSE": "BSD Simplified License (BSD-2-Clause)",                                                                                                                                   # noqa: E231,E241,E501
    "BSD-2-Clause AND BSD-3-Clause": "BSD Simplified License (BSD-2-Clause), and BSD Revised License (BSD-3-Clause)",                                                                          # noqa: E231,E241,E501
    "BSD-3-Clause AND MIT": "BSD Revised License (BSD-3-Clause), and MIT License",                                                                                                             # noqa: E231,E241,E501
    "BSD-3-Clause OR MIT": "BSD Revised License (BSD-3-Clause) or MIT License",                                                                                                                # noqa: E231,E241,E501
    "BSD-3-CLAUSE;; ISC": "BSD Revised License (BSD-3-Clause) or Internet Systems Consortium License",                                                                                         # noqa: E231,E241,E501
    "BSD-3-CLAUSE;; MIT": "BSD Revised License (BSD-3-Clause) or MIT License",                                                                                                                 # noqa: E231,E241,E501
    "BSD-3-Clause": "BSD Revised License (BSD-3-Clause)",                                                                                                                                      # noqa: E231,E241,E501
    "BSD-3-CLAUSE": "BSD Revised License (BSD-3-Clause)",                                                                                                                                      # noqa: E231,E241,E501
    "BSD": "BSD Revised License (BSD-3-Clause)",                                                                                                                                               # noqa: E231,E241,E501
    "BSL-1.0": "Boost Software License Version 1.0",                                                                                                                                           # noqa: E231,E241,E501
    "bzip2-1.0.6": "bzip2 and libbzip2 License, Version 1.0.6",                                                                                                                                # noqa: E231,E241,E501
    "CC-BY-3.0": "Creative Commons Attribution Version 3.0 Unported License",                                                                                                                  # noqa: E231,E241,E501
    "CC-BY-4.0": "Creative Commons Attribution Version 4.0 International License",                                                                                                             # noqa: E231,E241,E501
    "CC0-1.0": "Creative Commons Zero Version 1.0 Universal",                                                                                                                                  # noqa: E231,E241,E501
    "CDLA-Permissive-2.0": "Community Data License Agreement Permissive Version 2.0",                                                                                                          # noqa: E231,E241,E501
    "CMU LICENSE (MIT-CMU)": "MIT License (CMU Variant)",                                                                                                                                      # noqa: E231,E241,E501
    "GNU GENERAL PUBLIC LICENSE _GPL_": "GNU General Public License (GPL)",                                                                                                                    # noqa: E231,E241,E501
    "GNU LIBRARY;; LESSER GENERAL PUBLIC LICENSE _LGPL_": "GNU Lesser General Public License (LGPL)",                                                                                          # noqa: E231,E241,E501
    "ISC AND (Apache-2.0 OR ISC) AND OpenSSL": "Internet Systems Consortium License, and Apache License Version 2.0 or Internet Systems Consortium License, and OpenSSL License",              # noqa: E231,E241,E501
    "ISC AND (Apache-2.0 OR ISC)": "Internet Systems Consortium License, and Apache License Version 2.0 or Internet Systems Consortium License",                                               # noqa: E231,E241,E501
    "ISC LICENSE _ISCL_": "Internet Systems Consortium License",                                                                                                                               # noqa: E231,E241,E501
    "ISC": "Internet Systems Consortium License",                                                                                                                                              # noqa: E231,E241,E501
    "LICENSEREF-NVIDIA-CUFILE-LICENSE": "NVIDIA Proprietary License",                                                                                                                          # noqa: E231,E241,E501
    "LICENSEREF-NVIDIA-CUSPARSELT-LICENSE": "NVIDIA Proprietary License",                                                                                                                      # noqa: E231,E241,E501
    "LICENSEREF-NVIDIA-PROPRIETARY": "NVIDIA Proprietary License",                                                                                                                             # noqa: E231,E241,E501
    "LICENSEREF-NVIDIA-SOFTWARE-LICENSE": "NVIDIA Proprietary License",                                                                                                                        # noqa: E231,E241,E501
    "MIT AND Apache-2.0": "MIT License, and Apache License Version 2.0",                                                                                                                       # noqa: E231,E241,E501
    "MIT AND BSD-3-Clause": "MIT License, and BSD Revised License (BSD-3-Clause)",                                                                                                             # noqa: E231,E241,E501
    "MIT AND Unicode-DFS-2016": "MIT License, and Unicode Data Files and Software 2016",                                                                                                       # noqa: E231,E241,E501
    "MIT LICENSE_ APACHE LICENSE_ VERSION 2.0": "MIT License or Apache License Version 2.0",                                                                                                   # noqa: E231,E241,E501
    "MIT LICENSE;; APACHE SOFTWARE LICENSE": "MIT License or Apache Software License Version 2.0",                                                                                             # noqa: E231,E241,E501
    "MIT LICENSE;; MOZILLA PUBLIC LICENSE 2.0 _MPL 2.0_": "MIT License or Mozilla Public License Version 2.0",                                                                                 # noqa: E231,E241,E501
    "MIT LICENSE": "MIT License",                                                                                                                                                              # noqa: E231,E241,E501
    "MIT NO ATTRIBUTION LICENSE _MIT-0_": "MIT No Attribution License",                                                                                                                        # noqa: E231,E241,E501
    "MIT OR Apache2": "MIT License or Apache License Version 2.0",                                                                                                                             # noqa: E231,E241,E501
    "MIT OR MPL-2.0": "MIT License or Mozilla Public License Version 2.0",                                                                                                                     # noqa: E231,E241,E501
    "MIT OR Unlicense": "MIT License or The Unlicense",                                                                                                                                        # noqa: E231,E241,E501
    "MIT-0": "MIT No Attribution License",                                                                                                                                                     # noqa: E231,E241,E501
    "MIT-CMU": "MIT License (CMU Variant)",                                                                                                                                                    # noqa: E231,E241,E501
    "MIT;; MPL-2.0": "MIT License or Mozilla Public License Version 2.0",                                                                                                                      # noqa: E231,E241,E501
    "MIT;; PSF-2.0": "MIT License or Python Software Foundation License Version 2.0",                                                                                                          # noqa: E231,E241,E501
    "MIT;; PYTHON-2.0": "MIT License or Python Software Foundation License Version 2.0",                                                                                                       # noqa: E231,E241,E501
    "MIT_;; MPL-2.0;; _Apache-2.0": "MIT License or Mozilla Public License Version 2.0 or Apache License Version 2.0",                                                                         # noqa: E231,E241,E501
    "MIT": "MIT License",                                                                                                                                                                      # noqa: E231,E241,E501
    "MOZILLA PUBLIC LICENSE 2.0 _MPL 2.0_": "Mozilla Public License Version 2.0",                                                                                                              # noqa: E231,E241,E501
    "MOZILLA PUBLIC LICENSE 2.0 (MPL 2.0)": "Mozilla Public License Version 2.0",                                                                                                              # noqa: E231,E241,E501
    "MPL-2.0": "Mozilla Public License Version 2.0",                                                                                                                                           # noqa: E231,E241,E501
    "NVIDIA PROPRIETARY SOFTWARE": "NVIDIA Proprietary License",                                                                                                                               # noqa: E231,E241,E501
    "OpenSSL": "OpenSSL License",                                                                                                                                                              # noqa: E231,E241,E501
    "Other_Proprietary License": "Apache License Version 2.0 or MIT License or NVIDIA Proprietary License",                                                                                    # noqa: E231,E241,E501
    "OTHER_PROPRIETARY LICENSE": "Apache License Version 2.0 or MIT License or NVIDIA Proprietary License",                                                                                    # noqa: E231,E241,E501
    "PSF-2.0": "Python Software Foundation License Version 2.0",                                                                                                                               # noqa: E231,E241,E501
    "PYTHON SOFTWARE FOUNDATION LICENSE": "Python Software Foundation License Version 2.0",                                                                                                    # noqa: E231,E241,E501
    "Python-2.0": "Python Software Foundation License Version 2.0",                                                                                                                            # noqa: E231,E241,E501
    "TabsData License": "TabsData License",                                                                                                                                                    # noqa: E231,E241,E501
    "THE UNLICENSE _UNLICENSE_": "The Unlicense",                                                                                                                                              # noqa: E231,E241,E501
    "THE UNLICENSE (UNLICENSE)": "The Unlicense",                                                                                                                                              # noqa: E231,E241,E501
    "Unicode-3.0": "Unicode License Version 3.0",                                                                                                                                              # noqa: E231,E241,E501
    "UNKNOWN": "The Unknown License",                                                                                                                                                          # noqa: E231,E241,E501
    "Unlicense": "The Unlicense",                                                                                                                                                              # noqa: E231,E241,E501
    "UNLICENSED": "The Unlicense",                                                                                                                                                             # noqa: E231,E241,E501
    "WTFPL": "Do What The F*ck You Want To Public License",                                                                                                                                    # noqa: E231,E241,E501
    "Zlib": "Zlib License",                                                                                                                                                                    # noqa: E231,E241,E501
}
# fmt: on


def get_custom_license(_c_name, c_license):
    key = c_license.strip()
    if key in normalized_licenses:
        return normalized_licenses[key]
    key_lower = key.lower()
    for normalized_key, normalized_value in normalized_licenses.items():
        if normalized_key.lower() == key_lower:
            return normalized_value
    logger.error(f"No label for crate license '{c_license}'")
    exit(1)


def ignored_dependency(dependency):
    # Build-time only dependencies that don't get included in final binaries.
    # These come from pyo3-stub-gen which is only used to generate Python stub files.
    build_dependencies = {
        "malachite",
        "malachite-base",
        "malachite-bigint",
        "malachite-nz",
        "malachite-q",
        "pyo3-stub-gen",
        "pyo3-stub-gen-derive",
    }

    km_crates = {
        "kcommon",
        "km",
        "kpr",
        "pod-runner",
    }

    return (
        dependency == "tabsdata"
        or "tabsdata" in dependency
        or dependency in km_crates
        or dependency.startswith("ta-")
        or dependency.startswith("tc-")
        or dependency.startswith("td-")
        or dependency.startswith("te-")
        or dependency.startswith("tk-")
        or dependency.startswith("tm-")
        or dependency.startswith("to-")
        or dependency.startswith("tp-")
        or dependency.startswith("ty-")
        or dependency.startswith("tz-")
        or dependency in build_dependencies
    )


os.makedirs(TARGET_DIR, exist_ok=True)

if os.path.exists(TARGET_FILE):
    os.remove(TARGET_FILE)

cargo_tomls = []
skip = {".claude", "cache", "node_modules", "target", "tabsdata-ui", "venv"}
for project in PROJECTS:
    for root, dirs, files in os.walk(project, topdown=True, followlinks=True):
        if ".retired" in files:
            dirs[:] = []
            continue
        dirs[:] = [d for d in dirs if d not in skip]
        if "Cargo.toml" in files:
            logger.debug(f"🍅 Found manifest at {root}")
            cargo_tomls.append(os.path.join(root, "Cargo.toml"))

aggregated = {}
for cargo_toml in cargo_tomls:
    cargo_output = None
    try:
        logger.debug(f"🍅 Processing manifest: {cargo_toml}")
        result = subprocess.run(
            [
                "cargo",
                "license",
                "--manifest-path",
                cargo_toml,
                "--json",
            ],
            capture_output=True,
            text=True,
            check=True,
            encoding="utf-8",
            errors="strict",
        )
        cargo_output = result.stdout
    except subprocess.CalledProcessError as e:
        logger.error(f"❌ Error running cargo license for manifest {cargo_toml}: {e}")
        exit(1)
    except Exception as e:
        logger.error(
            "❌ Error processing response from cargo license for manifest"
            f" {cargo_toml}: {e}"
        )
        exit(1)

    try:
        packages = json.loads(cargo_output)
    except json.JSONDecodeError as e:
        logger.error(
            "❌ Error parsing json output from cargo license for manifest"
            f" {cargo_toml}: {e}"
        )
        continue

    for pkg in packages:
        name = pkg.get("name", "")
        if not name:
            logger.error(f"❌ Found packages with ho name in manifest {cargo_toml}")
            exit(1)
        if name in aggregated:
            continue
        aggregated[name] = {
            "name": name,
            "version": pkg.get("version", ""),
            "license": pkg.get("license", ""),
        }

licenses_csv_data = [
    f'"{pkg["name"]}","{pkg["version"]}","{pkg["license"]}"'
    for pkg in aggregated.values()
]
csv_output = "\n".join(licenses_csv_data)

csv_file = io.StringIO(csv_output)
reader = csv.reader(csv_file)
data = list(reader)
data = [row for row in data if not ignored_dependency(row[0])]
for row in data:
    dependency_name_tag = row[0]
    dependency_license_tag = row[2]
    custom_license = get_custom_license(dependency_name_tag, dependency_license_tag)
    row[2] = custom_license
data.sort(key=lambda x: (x[2], x[0]))

headers = ["Name", "Version", "License"]
content = (
    "This project includes code from the following Rust crates and versions (grouped by"
    " license):\n\n"
)
content += tabulate(data, headers=headers, tablefmt="fancy_grid")

with open(TARGET_FILE, "w", encoding="utf-8") as f:
    f.write(content + "\n")

with open(TARGET_CSV, "w", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerows(data)

# logger.debug(content)
