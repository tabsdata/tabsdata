#
# Copyright 2026 Tabsdata Inc.
#

"""Fixture dataclasses for the ``redshiftserverless`` backend: an Amazon
Redshift Serverless workgroup.

A domain is a database owned by a user of the same name, its ``public`` schema,
and a staging prefix in the system's bucket. The system's access key signs in
as the database user Redshift maps its IAM identity to (``db_user``,
``IAM:<name>``), one for every domain of the workgroup, which each domain grants
its database and schema to; ``copy_role_arn`` is the role ``COPY`` reads the
bucket as.

Tables a test writes through the access key belong to ``db_user``, not to the
domain's ``user``, so a test reads them back through the access key too.
"""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import ClassVar

from pydantic.dataclasses import dataclass

from tabsdatax.itest.fixture.backend import Domain, StorageOptions, System, require


@dataclass(frozen=True)
class RedshiftServerlessSystem(System):
    system_type: ClassVar[str] = "redshiftserverless"
    name: str
    system_kind: str
    deployment: str
    host: str
    port: str
    database: str
    workgroup: str
    iam_db_user: str  # the database user the access key signs in as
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
class RedshiftServerlessDomain(Domain):
    system_type: ClassVar[str] = "redshiftserverless"
    name: str
    system_kind: str
    deployment: str
    host: str
    port: str
    database: str
    schema: str
    user: str  # owns the database and its schema
    password: str
    db_user: str  # what the access key signs in as: IAM:<name>, shared
    workgroup: str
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


def redshiftserverless_system(name: str):
    return require(name, RedshiftServerlessSystem)


def redshiftserverless_domain(name: str):
    return require(name, RedshiftServerlessDomain)
