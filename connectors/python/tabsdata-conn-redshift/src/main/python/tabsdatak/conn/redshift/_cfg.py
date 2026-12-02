#
# Copyright 2026 Tabsdata Inc.
#

"""The keys of `RedshiftDestConn.conn_cfg` and of `RedshiftDest.dest_cfg`.

A `conn_cfg` key carries the name of the library it configures as its
prefix, which is stripped before the value is forwarded.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

REDSHIFT_CONNECTOR_PREFIX = "redshift_connector."
BOTO3_PREFIX = "boto3."
BOTOCORE_PREFIX = "botocore."

CONN_CFG_PREFIXES = (REDSHIFT_CONNECTOR_PREFIX, BOTO3_PREFIX, BOTOCORE_PREFIX)

# What the connector sets itself, per prefix.
RESERVED = {
    REDSHIFT_CONNECTOR_PREFIX: frozenset({
        "host",
        "port",
        "database",
        "user",
        "password",
        "iam",
        "access_key_id",
        "secret_access_key",
        "region",
        "max_prepared_statements",
        "cluster_identifier",
        "db_user",
    }),
    BOTO3_PREFIX: frozenset({
        "service_name",
        "region_name",
        "aws_access_key_id",
        "aws_secret_access_key",
        "config",
    }),
    BOTOCORE_PREFIX: frozenset({"region_name"}),
}

STAGING_FILE_MB_DEFAULT = 100
# Redshift takes a file of up to 1 GB as one unit of work.
STAGING_FILE_MB_LIMIT = 1024

MERGE_MODES = ("redshift", "sql")
MERGE_MODE_DEFAULT = "redshift"


def forwarded(conn_cfg: Mapping[str, Any] | None, prefix: str) -> dict[str, Any]:
    """The ``conn_cfg`` entries addressed to ``prefix``, with it stripped."""
    return {
        key.removeprefix(prefix): value
        for key, value in (conn_cfg or {}).items()
        if key.startswith(prefix)
    }
