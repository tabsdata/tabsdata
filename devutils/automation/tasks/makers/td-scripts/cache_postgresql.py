#
# Copyright 2026 Tabsdata Inc.
#

import hashlib
import importlib
import importlib.util
import io
import json
import os
import re
import secrets
import shlex
import shutil
import ssl
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from types import ModuleType

from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)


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


THESEUS_REPOSITORY = "theseus-rs/postgresql-binaries"
RELEASES_API = f"https://api.github.com/repos/{THESEUS_REPOSITORY}/releases/latest"

PINNED_VERSION = "18.6.0"
RELEASE_DOWNLOAD = (
    f"https://github.com/{THESEUS_REPOSITORY}/releases/download"
    "/{version}/postgresql-{version}-{target}.tar.gz"
)

GITHUB_HOSTS = frozenset({"api.github.com", "github.com"})

PGVECTOR_VERSION = "0.8.6"
PGVECTOR_MARKER = ".td-pgvector"
HOMEBREW_PGVECTOR = "https://ghcr.io/v2/homebrew/core/pgvector"
HOMEBREW_HEADERS = {"Authorization": "Bearer QQ=="}
OCI_INDEX = "application/vnd.oci.image.index.v1+json"
PGDG_PGVECTOR_BUILD = "1.pgdg22.04+2"
PGDG_PGVECTOR_PACKAGE = (
    "/pub/repos/apt/pool/main/p/pgvector"
    "/postgresql-{major}-pgvector_{version}-{build}_{arch}.deb"
)
# PGDG's pool keeps only the current build of a package; a build it has replaced
# lives on in its archive, under the same path.
PGDG_PGVECTOR_DOWNLOADS = (
    "https://apt.postgresql.org" + PGDG_PGVECTOR_PACKAGE,
    "https://apt-archive.postgresql.org" + PGDG_PGVECTOR_PACKAGE,
)
WINDOWS_PGVECTOR_DOWNLOAD = (
    "https://github.com/andreiramani/pgvector_pgsql_windows/releases/download"
    "/{version}_{major}/vector.v{version}-pg{major}.zip"
)
PGVECTOR_LIBRARY = re.compile(r"\.(dll|dylib|so)$")
PGVECTOR_EXTENSION = re.compile(r"\.(control|sql)$")

DOWNLOAD_ATTEMPTS = 8
DOWNLOAD_BACKOFF_SECONDS = 4
DOWNLOAD_CHUNK_BYTES = 64 * 1024
CONNECT_TIMEOUT_SECONDS = 32
REQUEST_TIMEOUT_SECONDS = 128


@dataclass
class Report:
    target_triple: str | None = None
    target_triple_source: str | None = None
    target_triple_td_target: str | None = None
    target_triple_rustc: str | None = None
    version_pin_environment: str | None = None
    version: str | None = None
    version_source: str | None = None
    releases_api: str = field(default_factory=lambda: RELEASES_API)
    authenticated: bool = field(default_factory=lambda: GITHUB_TOKEN is not None)
    cache_directory: Path | None = None
    archive_filename: str | None = None
    archive_path: Path | None = None
    archive_already_cached: bool | None = None
    archive_size_bytes: int | None = None
    download_url: str | None = None
    download_attempts_used: int = 0
    version_marker_path: Path | None = None
    version_marker_written: bool = False
    bundled: bool | None = None
    bundle_skipped_reason: str | None = None
    pgvector: str | None = None
    archive_changed: bool = False
    embedded_cleaned: str | None = None
    outcome: str = "not started"
    error: str | None = None
    warnings: list[str] = field(default_factory=list)

    def warn(self, message: str) -> None:
        self.warnings.append(message)

    def emit(self) -> None:
        caption_width = 28

        def row(caption: str, value: object) -> str:
            padded = (caption + " ").ljust(caption_width, ".")
            return f"{padded}: {value}"

        header = "===== PostgreSQL cache priming report ====="
        footer = "=" * (caption_width + 1)

        lines: list[str] = []
        lines.append("♻️ Priming embedded PostgreSQL archive cache")
        lines.append(header)
        lines.append(row("outcome", self.outcome))
        lines.append(row("target triple", self.target_triple or "<unresolved>"))
        lines.append(
            row("target triple source", self.target_triple_source or "<unresolved>")
        )
        lines.append(
            row("target triple (td_target)", self.target_triple_td_target or "<unset>")
        )
        lines.append(
            row("target triple (rustc)", self.target_triple_rustc or "<unresolved>")
        )
        lines.append(row("resolved version", self.version or "<unresolved>"))
        lines.append(row("version source", self.version_source or "<unresolved>"))
        if self.version_pin_environment:
            lines.append(
                row(
                    "version pin (env)",
                    f"TD_POSTGRESQL_VERSION={self.version_pin_environment}",
                )
            )
        lines.append(row("theseus releases api", self.releases_api))
        lines.append(
            row(
                "github authentication",
                "gh auth token" if self.authenticated else "<unauthenticated>",
            )
        )
        lines.append(row("cache directory", self.cache_directory or "<unresolved>"))
        lines.append(row("archive filename", self.archive_filename or "<unresolved>"))
        lines.append(row("archive path", self.archive_path or "<unresolved>"))
        if self.archive_already_cached is None:
            lines.append(row("archive already cached", "<unknown>"))
        else:
            lines.append(row("archive already cached", self.archive_already_cached))
        if self.archive_size_bytes is not None:
            lines.append(row("archive size (bytes)", self.archive_size_bytes))
        if self.download_url:
            lines.append(row("download url", self.download_url))
            lines.append(
                row(
                    "download attempts used",
                    f"{self.download_attempts_used}/{DOWNLOAD_ATTEMPTS}",
                )
            )
        if self.bundled is None:
            lines.append(row("libraries bundled", "<not attempted>"))
        elif self.bundled:
            lines.append(row("libraries bundled", "yes (self-contained)"))
        else:
            lines.append(row("libraries bundled", f"no ({self.bundle_skipped_reason})"))
        lines.append(row("pgvector", self.pgvector or "<not attempted>"))
        lines.append(row("archive changed", self.archive_changed))
        lines.append(
            row("embedded archive cleaned", self.embedded_cleaned or "<not needed>")
        )
        lines.append(
            row("version marker path", self.version_marker_path or "<not provided>")
        )
        lines.append(row("version marker written", self.version_marker_written))
        if self.outcome == "success" and self.version:
            lines.append(
                row("environment pin to apply", f"POSTGRESQL_VERSION==={self.version}")
            )
        if self.warnings:
            lines.append("warnings:")
            for warning in self.warnings:
                lines.append(f"  - {warning}")
        if self.error:
            lines.append(row("error", self.error))
        lines.append(footer)

        emit_logger = logger.error if self.error else logger.debug
        for line in lines:
            emit_logger(line)


def resolve_target_triple(report: Report) -> str:
    td_target = os.getenv("TD_TARGET")
    if td_target:
        report.target_triple_td_target = td_target

    rustc_target: str | None = None
    try:
        completed = subprocess.run(
            ["rustc", "-vV"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (
        FileNotFoundError,
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
    ) as error:
        if not td_target:
            raise RuntimeError(
                f"Cannot determine target triple: 'rustc -vV' failed: {error}"
            ) from error
    else:
        for line in completed.stdout.splitlines():
            if line.startswith("host:"):
                host = line.split(":", 1)[1].strip()
                if host:
                    rustc_target = host
                    break
        if rustc_target is None and not td_target:
            raise RuntimeError(
                "Cannot determine target triple: 'rustc -vV' output had no"
                f" 'host:' line:\n{completed.stdout}"
            )

    report.target_triple_rustc = rustc_target

    if td_target:
        report.target_triple = td_target
        report.target_triple_source = "td_target"
    else:
        report.target_triple = rustc_target
        report.target_triple_source = "rustc"
    return report.target_triple


def resolve_github_token() -> str | None:
    try:
        completed = subprocess.run(
            ["gh", "auth", "token"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except (
        FileNotFoundError,
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
    ):
        return None
    token = completed.stdout.strip()
    return token or None


GITHUB_TOKEN = resolve_github_token()


def equivalent_curl(
    url: str, accept: str | None = None, output: Path | None = None
) -> str:
    parts = ["curl"]
    parts += ["--fail"]
    parts += ["--location"]
    parts += ["--show-error"]
    parts += ["--retry", str(DOWNLOAD_ATTEMPTS)]
    parts += ["--retry-delay", str(DOWNLOAD_BACKOFF_SECONDS)]
    parts += ["--retry-all-errors"]
    parts += ["--connect-timeout", str(CONNECT_TIMEOUT_SECONDS)]
    parts += ["--max-time", str(REQUEST_TIMEOUT_SECONDS)]
    if accept:
        parts += ["-H", f"Accept: {accept}"]
    if GITHUB_TOKEN:
        parts += ["-H", "Authorization: Bearer $(gh auth token)"]
    if output is not None:
        parts += ["-o", str(output)]
    parts.append(url)
    return " ".join(shlex.quote(part) for part in parts)


def is_github_url(url: str) -> bool:
    return urllib.parse.urlsplit(url).hostname in GITHUB_HOSTS


def open_url(url: str, accept: str | None = None, headers: dict | None = None):
    request = urllib.request.Request(url)
    if accept:
        request.add_header("Accept", accept)
    if GITHUB_TOKEN and is_github_url(url):
        request.add_header("Authorization", f"Bearer {GITHUB_TOKEN}")
    for name, value in (headers or {}).items():
        request.add_header(name, value)
    context = ssl.create_default_context()
    return urllib.request.urlopen(
        request, timeout=REQUEST_TIMEOUT_SECONDS, context=context
    )


def is_not_found(error: Exception) -> bool:
    return isinstance(error, urllib.error.HTTPError) and error.code == 404


def resolve_version(report: Report) -> str:
    override = os.getenv("TD_POSTGRESQL_VERSION")
    if override:
        report.version_pin_environment = override
        report.version = override
        report.version_source = "TD_POSTGRESQL_VERSION (environment override)"
        logger.debug(
            f"Using PostgreSQL version override from TD_POSTGRESQL_VERSION: {override}"
        )
        return override

    report.version = PINNED_VERSION
    report.version_source = "PINNED_VERSION (cache_postgresql.py)"
    logger.debug(f"Using pinned PostgreSQL version: {PINNED_VERSION}")
    return PINNED_VERSION


def fetch_latest_version(report: Report) -> str:
    logger.debug(f"Resolving latest PostgreSQL version from: {RELEASES_API}")
    last_error: Exception | None = None
    with Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]{task.description}"),
        TimeElapsedColumn(),
        transient=False,
    ) as progress:
        for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
            description = (
                f"Resolve latest postgresql embedded version attempt "
                f"{attempt}/{DOWNLOAD_ATTEMPTS}"
            )
            task = progress.add_task(description, total=None)
            try:
                with open_url(
                    RELEASES_API, accept="application/vnd.github+json"
                ) as response:
                    payload = json.loads(response.read().decode("utf-8"))
                tag = payload.get("tag_name")
                if not tag:
                    raise RuntimeError("GitHub API response missing tag_name.")
                progress.update(task, description=f"{description} ok ({tag})")
                progress.stop_task(task)
                report.version = tag
                report.version_source = f"theseus-rs latest release ({RELEASES_API})"
                logger.debug(f"Resolved latest theseus-rs PostgreSQL release: {tag}")
                return tag
            except (
                urllib.error.URLError,
                TimeoutError,
                json.JSONDecodeError,
                RuntimeError,
            ) as error:
                last_error = error
                progress.update(task, description=f"{description} FAILED")
                progress.stop_task(task)
                report.warn(
                    f"version resolution attempt {attempt}/{DOWNLOAD_ATTEMPTS}"
                    f" failed: {error}"
                )
                if attempt < DOWNLOAD_ATTEMPTS:
                    time.sleep(DOWNLOAD_BACKOFF_SECONDS * attempt)
    report.warn(
        "equivalent command to reproduce version-resolution failure:"
        f" {equivalent_curl(RELEASES_API, accept='application/vnd.github+json')}"
    )
    raise RuntimeError(
        "Could not resolve latest PostgreSQL release after"
        f" {DOWNLOAD_ATTEMPTS} attempts: {last_error}"
    )


def download(
    url: str,
    destination: Path,
    report: Report,
    what: str = f"PostgreSQL {PINNED_VERSION}",
    headers: dict | None = None,
    sha256: str | None = None,
    fallbacks: tuple[str, ...] = (),
) -> None:
    pending = list(fallbacks)
    temporary = destination.with_suffix(destination.suffix + ".partial")
    if temporary.exists():
        temporary.unlink()

    last_error: Exception | None = None
    with Progress(
        TextColumn("[bold blue]{task.description}"),
        BarColumn(),
        DownloadColumn(),
        TransferSpeedColumn(),
        TimeRemainingColumn(),
        transient=False,
    ) as progress:
        for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
            report.download_attempts_used = attempt
            description = f"{what} download attempt {attempt}/{DOWNLOAD_ATTEMPTS}"
            task = progress.add_task(description, total=None)
            logger.debug(
                f"Downloading {what} (attempt {attempt}/{DOWNLOAD_ATTEMPTS}): {url}"
            )
            try:
                with (
                    open_url(url, headers=headers) as response,
                    open(temporary, "wb") as output_file,
                ):
                    content_length = response.headers.get("Content-Length")
                    if content_length:
                        try:
                            progress.update(task, total=int(content_length))
                        except ValueError:
                            pass
                    while True:
                        chunk = response.read(DOWNLOAD_CHUNK_BYTES)
                        if not chunk:
                            break
                        output_file.write(chunk)
                        progress.update(task, advance=len(chunk))
                progress.update(task, description=f"{description} ok")
                progress.stop_task(task)
                if sha256 is not None:
                    found = hashlib.sha256(temporary.read_bytes()).hexdigest()
                    if found != sha256:
                        temporary.unlink()
                        raise RuntimeError(
                            f"{what} from {url} has SHA-256 {found}; expected {sha256}."
                        )
                temporary.replace(destination)
                logger.debug(f"{what} cached at: {destination}")
                return
            except (urllib.error.URLError, TimeoutError, OSError) as error:
                last_error = error
                progress.update(task, description=f"{description} FAILED")
                progress.stop_task(task)
                report.warn(
                    f"download attempt {attempt}/{DOWNLOAD_ATTEMPTS} failed: {error}"
                )
                if temporary.exists():
                    temporary.unlink()
                if pending and is_not_found(error):
                    report.warn(f"{what} is not at {url}; trying {pending[0]}")
                    url = pending.pop(0)
                elif attempt < DOWNLOAD_ATTEMPTS:
                    time.sleep(DOWNLOAD_BACKOFF_SECONDS * attempt)

    report.warn(
        "equivalent command to reproduce download failure:"
        f" {equivalent_curl(url, output=destination)}"
    )
    raise RuntimeError(
        f"Could not download {what} after {DOWNLOAD_ATTEMPTS} attempts: {last_error}"
    )


ALMALINUX_IMAGE = "almalinux:9.6"

BUNDLE_PACKAGES = (
    "patchelf binutils openssl-libs libxml2 libxslt krb5-libs libzstd"
    " lz4-libs zlib uuid"
)


BUNDLE_MARKER = ".td-bundled"


def portable_linux_required() -> bool:
    return os.getenv("TD_PORTABLE_LINUX", "").lower() in {"1", "true", "yes", "y", "on"}


def bundler_script() -> Path:
    return Path(__file__).resolve().parent / "bundle_postgresql.sh"


def expected_bundler_version() -> str | None:
    try:
        for line in bundler_script().read_text().splitlines():
            if line.startswith("BUNDLER_VERSION="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return None


def is_bundled(archive_path: Path) -> bool:
    expected = expected_bundler_version()
    try:
        with tarfile.open(archive_path, "r:gz") as tar:
            for member in tar.getmembers():
                if Path(member.name).name != BUNDLE_MARKER:
                    continue
                handle = tar.extractfile(member)
                content = handle.read().decode() if handle else ""
                for line in content.splitlines():
                    if line.startswith("bundler-version="):
                        found = line.split("=", 1)[1].strip()
                        if found == expected:
                            return True
                        logger.debug(
                            f"♻️ Cached bundle was built by bundler {found},"
                            f" current is {expected}; rebundling."
                        )
                        return False
                return False
    except (tarfile.TarError, OSError) as error:
        logger.debug(
            f"♻️ Cannot inspect {archive_path} ({error}); treating as unbundled."
        )
    return False


def bundle_archive(archive_path: Path, target: str, report: Report) -> None:
    if "linux" not in target:
        report.bundled = False
        report.bundle_skipped_reason = f"not a linux target ({target})"
        return

    script = bundler_script()
    if not script.is_file():
        report.bundled = False
        report.bundle_skipped_reason = f"bundler not found: {script}"
        report.warn(f"PostgreSQL archive left unbundled: {script} is missing.")
        return

    if not shutil.which("docker"):
        if portable_linux_required():
            raise RuntimeError(
                "TD_PORTABLE_LINUX is set but docker is not available."
                f" Bundling needs it to collect libraries from {ALMALINUX_IMAGE},"
                " and an unbundled PostgreSQL is not portable."
            )
        report.bundled = False
        report.bundle_skipped_reason = "docker not available"
        report.warn(
            "PostgreSQL archive left unbundled: docker is required to collect"
            f" libraries from {ALMALINUX_IMAGE}. The archive works on this"
            " machine but is NOT portable; a release build must bundle it."
        )
        return

    platform = "linux/arm64" if target.startswith("aarch64") else "linux/amd64"
    with tempfile.TemporaryDirectory(prefix="td-pg-bundle-") as workspace:
        work = Path(workspace)
        with tarfile.open(archive_path, "r:gz") as tar:
            tar.extractall(work, filter="data")
        roots = [entry for entry in work.iterdir() if entry.is_dir()]
        if len(roots) != 1:
            report.bundled = False
            report.bundle_skipped_reason = (
                f"unexpected archive layout: {len(roots)} top-level directories"
            )
            report.warn("PostgreSQL archive left unbundled: unexpected layout.")
            return
        root = roots[0]

        shutil.copy2(script, work / script.name)
        command = [
            "docker",
            "run",
            "--rm",
            "--platform",
            platform,
            "-v",
            f"{work}:/work",
            "-w",
            "/work",
            ALMALINUX_IMAGE,
            "sh",
            "-c",
            f"set -e; dnf install -y -q epel-release;"
            f" dnf install -y -q {BUNDLE_PACKAGES};"
            f" sh /work/{script.name} /work/{root.name}",
        ]
        logger.debug(f"♻️ Bundling PostgreSQL libraries: {shlex.join(command)}")
        completed = subprocess.run(command, capture_output=True, text=True)
        for line in (completed.stdout or "").splitlines():
            logger.debug(f"  {line}")
        if completed.returncode != 0:
            for line in (completed.stderr or "").splitlines()[-20:]:
                logger.error(f"  {line}")
            raise RuntimeError(
                "Bundling the PostgreSQL archive failed with exit code"
                f" {completed.returncode}. The archive would not be portable."
            )

        with tarfile.open(archive_path, "w:gz") as tar:
            tar.add(root, arcname=root.name)

    report.bundled = True
    report.archive_size_bytes = archive_path.stat().st_size


def cache_directory() -> Path:
    return Path.home() / ".theseus" / "postgresql"


def cache_archive(
    cache_directory_path: Path, version: str, target: str, report: Report
) -> None:
    archive_name = f"postgresql-{version}-{target}.tar.gz"
    archive_path = cache_directory_path / archive_name
    report.archive_filename = archive_name
    report.archive_path = archive_path

    if archive_path.is_file() and archive_path.stat().st_size > 0:
        report.archive_already_cached = True
        report.archive_size_bytes = archive_path.stat().st_size
    else:
        report.archive_already_cached = False
        url = RELEASE_DOWNLOAD.format(version=version, target=target)
        report.download_url = url
        download(url, archive_path, report)
        report.archive_changed = True

    if not is_bundled(archive_path):
        bundle_archive(archive_path, target, report)
        if report.bundled:
            report.archive_changed = True
    else:
        report.bundled = True
        report.bundle_skipped_reason = "already bundled"

    if has_pgvector(archive_path):
        report.pgvector = f"{PGVECTOR_VERSION} (already installed)"
    else:
        add_pgvector(archive_path, version, target, report)
        report.archive_changed = True
    report.archive_size_bytes = archive_path.stat().st_size


def major_of(version: str) -> str:
    return version.split(".", 1)[0]


def pgvector_archive_name(version: str, major: str, target: str) -> str:
    if target.endswith("windows-msvc"):
        return f"pgvector-{version}-pg{major}-{target}.zip"
    if target.endswith("linux-gnu"):
        return f"pgvector-{version}-pg{major}-{target}.deb"
    return f"pgvector-{version}-{target}.bottle.tar.gz"


def debian_architecture(target: str) -> str:
    return "arm64" if target.startswith("aarch64") else "amd64"


def macos_version(entry: dict) -> tuple[int, ...]:
    text = entry.get("platform", {}).get("os.version", "")
    return tuple(int(number) for number in re.findall(r"\d+", text)) or (0,)


def select_bottle(index: dict, version: str, target: str) -> str:
    architecture = debian_architecture(target)
    found = [
        manifest
        for manifest in index.get("manifests", [])
        if manifest.get("platform", {}).get("os") == "darwin"
        and manifest.get("platform", {}).get("architecture") == architecture
        and manifest.get("annotations", {}).get("sh.brew.bottle.digest")
    ]
    if not found:
        raise RuntimeError(
            f"Homebrew has no pgvector {version} bottle for darwin/{architecture}."
        )
    oldest = min(found, key=macos_version)
    return oldest["annotations"]["sh.brew.bottle.digest"]


def pgvector_archive(version: str, major: str, target: str, report: Report) -> Path:
    path = cache_directory() / pgvector_archive_name(version, major, target)
    if path.is_file() and path.stat().st_size > 0:
        return path
    what = f"pgvector {version} ({target})"
    if target.endswith("windows-msvc"):
        url = WINDOWS_PGVECTOR_DOWNLOAD.format(version=version, major=major)
        download(url, path, report, what=what)
    elif target.endswith("linux-gnu"):
        urls = tuple(
            template.format(
                major=major,
                version=version,
                build=urllib.parse.quote(PGDG_PGVECTOR_BUILD),
                arch=debian_architecture(target),
            )
            for template in PGDG_PGVECTOR_DOWNLOADS
        )
        download(urls[0], path, report, what=what, fallbacks=urls[1:])
    elif target.endswith("apple-darwin"):
        with open_url(
            f"{HOMEBREW_PGVECTOR}/manifests/{version}",
            accept=OCI_INDEX,
            headers=HOMEBREW_HEADERS,
        ) as response:
            index = json.loads(response.read().decode("utf-8"))
        digest = select_bottle(index, version, target)
        download(
            f"{HOMEBREW_PGVECTOR}/blobs/sha256:{digest}",
            path,
            report,
            what=what,
            headers=HOMEBREW_HEADERS,
            sha256=digest,
        )
    else:
        raise RuntimeError(f"No pgvector build is published for {target}.")
    return path


def deb_data(deb: bytes) -> bytes:
    if not deb.startswith(b"!<arch>\n"):
        raise RuntimeError("Not a Debian package: no ar signature.")
    position = 8
    while position + 60 <= len(deb):
        header = deb[position : position + 60]
        name = header[:16].decode("ascii", "replace").strip().rstrip("/")
        size = int(header[48:58].decode("ascii").strip())
        if name.startswith("data.tar"):
            return deb[position + 60 : position + 60 + size]
        position += 60 + size + (size & 1)
    raise RuntimeError("A Debian package without its data.tar.")


def tar_members(tar: tarfile.TarFile, keep: re.Pattern) -> list[tuple[str, bytes]]:
    members = []
    for member in tar.getmembers():
        if member.isfile() and keep.search(member.name):
            handle = tar.extractfile(member)
            members.append((member.name, handle.read() if handle else b""))
    return members


def pgvector_members(archive: Path, major: str) -> list[tuple[str, bytes]]:
    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as zip_file:
            return [
                (info.filename, zip_file.read(info))
                for info in zip_file.infolist()
                if not info.is_dir()
            ]
    if archive.suffix == ".deb":
        data = io.BytesIO(deb_data(archive.read_bytes()))
        with tarfile.open(fileobj=data, mode="r:*") as tar:
            return tar_members(tar, re.compile(rf"/postgresql/{major}/"))
    with tarfile.open(archive, "r:gz") as tar:
        return tar_members(tar, re.compile(rf"/postgresql@{major}/"))


def install_pgvector(archive: Path, major: str, tree: Path) -> list[Path]:
    library_folder = tree / "lib"
    extension_folder = tree / "share" / "extension"
    placed = []
    for name, content in pgvector_members(archive, major):
        base = Path(name).name
        if PGVECTOR_LIBRARY.search(base):
            folder = library_folder
        elif PGVECTOR_EXTENSION.search(base):
            folder = extension_folder
        else:
            continue
        folder.mkdir(parents=True, exist_ok=True)
        (folder / base).write_bytes(content)
        placed.append(folder / base)
    if (
        not any(PGVECTOR_LIBRARY.search(path.name) for path in placed)
        or not (extension_folder / "vector.control").is_file()
    ):
        raise RuntimeError(
            f"{archive} has no pgvector build for PostgreSQL {major}"
            " (a library and vector.control)."
        )
    return placed


def has_pgvector(archive_path: Path) -> bool:
    expected = f"pgvector-version={PGVECTOR_VERSION}"
    try:
        with tarfile.open(archive_path, "r:gz") as tar:
            for member in tar.getmembers():
                if Path(member.name).name != PGVECTOR_MARKER:
                    continue
                handle = tar.extractfile(member)
                content = handle.read().decode("utf-8") if handle else ""
                return expected in content.splitlines()
    except (OSError, tarfile.TarError):
        return False
    return False


def add_pgvector(archive_path: Path, version: str, target: str, report: Report) -> None:
    major = major_of(version)
    vector = pgvector_archive(PGVECTOR_VERSION, major, target, report)
    work = archive_path.parent / f".work-{secrets.token_hex(8)}"
    work.mkdir()
    try:
        with tarfile.open(archive_path, "r:gz") as tar:
            tar.extractall(work, filter="data")
        roots = [entry for entry in work.iterdir() if entry.is_dir()]
        if len(roots) != 1 or not (roots[0] / "bin").is_dir():
            raise RuntimeError(
                f"{archive_path} is not a PostgreSQL tree: expected one top-level"
                f" folder holding bin/, found {sorted(entry.name for entry in roots)}."
            )
        root = roots[0]
        install_pgvector(vector, major, root)
        (root / PGVECTOR_MARKER).write_text(
            f"pgvector-version={PGVECTOR_VERSION}\n", encoding="utf-8"
        )
        rewritten = archive_path.with_suffix(archive_path.suffix + ".partial")
        with tarfile.open(rewritten, "w:gz") as tar:
            tar.add(root, arcname=root.name)
        rewritten.replace(archive_path)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    report.pgvector = f"{PGVECTOR_VERSION} (installed)"


CARGO_PROFILES_BY_FOLDER = {"debug": "dev"}


def embedded_archives(target: str, is_host: bool) -> list[Path]:
    pattern = "build/postgresql_embedded-*/out/postgresql.tar.gz"
    target_folder = Path("target")
    found = list((target_folder / target).glob(f"*/{pattern}"))
    if is_host:
        found += target_folder.glob(f"*/{pattern}")
    return sorted(found)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(DOWNLOAD_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


def refresh_embedded_archive(target: str, archive_path: Path, report: Report) -> None:
    if not Path("Cargo.toml").is_file():
        report.embedded_cleaned = "skipped (no cargo workspace here)"
        return
    is_host = target == report.target_triple_rustc
    expected = file_sha256(archive_path)
    stale = [
        embedded
        for embedded in embedded_archives(target, is_host)
        if file_sha256(embedded) != expected
    ]
    if not stale:
        return
    commands = []
    for embedded in stale:
        profile_folder = embedded.parents[3]
        profile = CARGO_PROFILES_BY_FOLDER.get(profile_folder.name, profile_folder.name)
        command = ["cargo", "clean", "-p", "postgresql_embedded", "--profile", profile]
        if profile_folder.parent.name == target:
            command += ["--target", target]
        if command not in commands:
            commands.append(command)
    for command in commands:
        completed = subprocess.run(
            command, capture_output=True, text=True, encoding="utf-8"
        )
        if completed.returncode != 0:
            report.warn(
                f"'{shlex.join(command)}' failed, so the next build may embed the"
                f" previous archive: {completed.stderr.strip()}"
            )
            report.embedded_cleaned = "failed"
            return
    report.embedded_cleaned = f"yes, {len(stale)} stale copies ({Path.cwd()})"


def run(report: Report) -> None:
    target = resolve_target_triple(report)
    version = resolve_version(report)

    cache_directory_path = cache_directory()
    report.cache_directory = cache_directory_path
    cache_directory_path.mkdir(parents=True, exist_ok=True)

    cache_archive(cache_directory_path, version, target, report)
    refresh_embedded_archive(target, report.archive_path, report)

    version_marker = sys.argv[1] if len(sys.argv) > 1 else None
    if version_marker:
        marker_path = Path(version_marker)
        report.version_marker_path = marker_path
        marker_path.write_text(version, encoding="utf-8")
        report.version_marker_written = True


def main() -> int:
    report = Report()
    exit_code = 0
    try:
        run(report)
        report.outcome = "success"
    except Exception as error:
        report.outcome = "failed"
        report.error = str(error)
        exit_code = 1
    finally:
        report.emit()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
