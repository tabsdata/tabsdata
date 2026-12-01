#
# Copyright 2026 Tabsdata Inc.
#

"""Fixture dataclasses for the ``redshiftprovisioned`` backend: an Amazon
Redshift provisioned cluster.

A domain is a database owned by a user of the same name, its ``public`` schema,
and a staging prefix in the system's bucket. The system's access key requests
database credentials for that same user (``db_user``), named with the cluster's
identifier (``cluster_id``); ``copy_role_arn`` is the role ``COPY`` reads the
bucket as.
"""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import ClassVar

from pydantic.dataclasses import dataclass

from tabsdatax.itest.fixture.backend import Domain, StorageOptions, System, require


@dataclass(frozen=True)
class RedshiftProvisionedSystem(System):
    system_type: ClassVar[str] = "redshiftprovisioned"
    name: str
    system_kind: str
    deployment: str
    host: str
    port: str
    database: str
    cluster_id: str
    region: str
    access_key: str
    secret_key: str
    bucket: str
    sys_path: PurePosixPath
    staging_uri: str
    storage_options: StorageOptions
    copy_role_arn: str
    version: str


@dataclass(frozen=True)
class RedshiftProvisionedDomain(Domain):
    system_type: ClassVar[str] = "redshiftprovisioned"
    name: str
    system_kind: str
    deployment: str
    host: str
    port: str
    database: str
    schema: str
    user: str  # owns the database and its schema
    password: str
    db_user: str  # what the access key signs in as: the owner itself
    cluster_id: str
    region: str
    access_key: str
    secret_key: str
    bucket: str
    sys_path: PurePosixPath
    staging_path: PurePosixPath  # the domain's own, under sys_path
    staging_uri: str
    storage_options: StorageOptions
    copy_role_arn: str
    version: str


def redshiftprovisioned_system(name: str):
    return require(name, RedshiftProvisionedSystem)


def redshiftprovisioned_domain(name: str):
    return require(name, RedshiftProvisionedDomain)
