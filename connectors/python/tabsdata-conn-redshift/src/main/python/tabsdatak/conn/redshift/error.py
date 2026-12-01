#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from tabsdatak.conn.common.error import (
    ConnException,
    ConnInitException,
)
from tabsdatak.error import (
    ErrorCode,
    ErrorDef,
)


class RedshiftValidateException(ConnException):
    """Cross-field validation failure for the Redshift connector.

    :categories: error
    """


class RedshiftRuntimeException(ConnException):
    """Runtime failure (plugin / I/O) for the Redshift connector.

    :categories: error
    """


class RedshiftErrorCode(ErrorCode):
    """Error codes for the Redshift connector.

    :categories: error

    One variant per validation / runtime site. Raise via
    `RedshiftErrorCode.REDSHIFT_N.exception`.
    """

    REDSHIFT_1 = ErrorDef(
        ConnInitException,
        "RedshiftDestConn validation failed",
    )  # RedshiftDestConn
    REDSHIFT_2 = ErrorDef(
        ConnInitException,
        "RedshiftDest validation failed",
    )  # RedshiftDest
    REDSHIFT_3 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.tables must be non-empty",
    )  # RedshiftDest.validate()
    REDSHIFT_4 = ErrorDef(
        RedshiftRuntimeException,
        "RedshiftDest tables/slot count mismatch (tables={tables}, slots={slots})",
    )  # _RedshiftDestPlugin: defensive recheck
    REDSHIFT_5 = ErrorDef(
        RedshiftRuntimeException,
        "Redshift connection failed (host={host})",
    )  # RedshiftSession / _RedshiftDestPlugin.write_out: connection failure
    REDSHIFT_6 = ErrorDef(
        RedshiftRuntimeException,
        "Redshift write failed (table={table})",
    )  # _RedshiftDestPlugin.write_out: load failure
    REDSHIFT_7 = ErrorDef(
        ConnInitException,
        "Cannot create S3Location",
    )  # S3Location (redshift-local)
    REDSHIFT_8 = ErrorDef(
        ConnInitException,
        "MergeCfg validation failed",
    )  # MergeCfg

    # --- Field-value rules (tabsdatak.conn.redshift) -----------------
    REDSHIFT_9 = ErrorDef(
        ConnInitException,
        "not a valid Redshift identifier (unquoted: a letter or underscore"
        " followed by letters, digits, underscores or dollar signs; or"
        " double-quoted for a special-char name): {value!r}",
    )  # IdentifierSpec / RedshiftColumnSpec
    REDSHIFT_10 = ErrorDef(
        ConnInitException,
        "not a valid COPY role (the ARN of an IAM role,"
        " arn:aws:iam::<account>:role/<name>, or 'default' for the default"
        " role of the cluster or namespace): {value!r}",
    )  # CopyRoleSpec

    # --- RedshiftDestConn ---------------------------------------------
    REDSHIFT_11 = ErrorDef(
        RedshiftRuntimeException,
        "RedshiftDestConn.{fields} must be set to log in to a provisioned"
        " cluster (host={host}); only a serverless workgroup takes neither",
    )  # connection_parameters
    REDSHIFT_13 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDestConn.conn_cfg key {key!r} names no library the connector"
        " forwards configuration to; a key starts with one of {prefixes}",
    )
    REDSHIFT_14 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDestConn.conn_cfg key {key!r} cannot be set: the connector"
        " sets it from the connection's own fields",
    )

    # --- RedshiftDest.validate() -------------------------------------
    REDSHIFT_15 = ErrorDef(
        RedshiftValidateException,
        'RedshiftDest.if_table_exists="merge" requires merge_cfg to be set',
    )
    REDSHIFT_16 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.merge_cfg is set but if_table_exists={if_table_exists!r};"
        ' merge_cfg only applies to if_table_exists="merge"',
    )
    REDSHIFT_17 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.merge_cfg has {cfgs} entries but tables has {tables}; the"
        " merge configs line up one-to-one with tables",
    )
    REDSHIFT_18 = ErrorDef(
        RedshiftValidateException,
        'RedshiftDest.watermark_column is set but if_table_exists="replace";'
        " a replace empties the target and reloads it, so rerunning one"
        " already leaves the same rows behind and there is nothing for a"
        " watermark to make idempotent",
    )
    REDSHIFT_19 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.dest_cfg[{key!r}] must be a whole number of megabytes"
        " from 1 to {limit}, got {value!r}",
    )

    REDSHIFT_29 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.dest_cfg[{key!r}] must be true or false, got {value!r}",
    )
    REDSHIFT_30 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.tables names {value!r} and {first!r}, which are one table"
        " to Redshift: it ignores the case of a name unless"
        " dest_cfg['redshift.case_sensitive_identifiers'] is true",
    )
    REDSHIFT_31 = ErrorDef(
        RedshiftValidateException,
        "RedshiftDest.dest_cfg[{key!r}] must be one of {allowed}, got {value!r}",
    )

    # --- Runtime ------------------------------------------------------
    REDSHIFT_20 = ErrorDef(
        RedshiftRuntimeException,
        "The staging bucket {bucket!r} is in region {actual!r}, not in"
        " {region!r}: Redshift loads parquet only from a bucket in its own"
        " region, which is the one RedshiftDestConn.staging names",
    )  # S3Staging.check_region
    REDSHIFT_21 = ErrorDef(
        RedshiftRuntimeException,
        "The Redshift endpoint {host!r} is in region {actual!r}, not in"
        " {region!r}: Redshift loads parquet only from a bucket in its own"
        " region, which is the one RedshiftDestConn.staging names",
    )  # check_endpoint_region
    REDSHIFT_22 = ErrorDef(
        RedshiftRuntimeException,
        "Could not stage the data for table {table} in s3://{bucket}/{prefix}",
    )  # S3Staging.stage
    REDSHIFT_23 = ErrorDef(
        RedshiftRuntimeException,
        "Column {column!r} of the data written to table {table} has the type"
        " {type}, which has no Redshift type to land in",
    )  # redshift_type
    REDSHIFT_24 = ErrorDef(
        RedshiftRuntimeException,
        "The data written to table {table} has the columns {columns}, which"
        " are one column to Redshift: it ignores the case of a column name"
        " unless dest_cfg['redshift.case_sensitive_identifiers'] is true",
    )  # staged columns
    REDSHIFT_25 = ErrorDef(
        RedshiftRuntimeException,
        "Table {table} shares no column with the incoming data, so a merge onto"
        " it would write nothing. Check the target name and that the frame's"
        " columns match the table's",
    )  # merge: nothing to write
    REDSHIFT_26 = ErrorDef(
        RedshiftRuntimeException,
        "MergeCfg.op_column={column!r} is not a column of the data written to"
        " table {table}, so the merge cannot read each row's i/u/d marker. Every"
        " incoming row has to carry it",
    )  # merge: op column absent from the data
    REDSHIFT_27 = ErrorDef(
        RedshiftRuntimeException,
        "MergeCfg.on names {columns}, which the data written to table {table}"
        " does not carry, so incoming rows cannot be matched against it. Every"
        " key column has to be a column of the frame",
    )  # merge: key column absent from the incoming data
    REDSHIFT_28 = ErrorDef(
        RedshiftRuntimeException,
        "MergeCfg column {column!r} matches {matches} of the data written to"
        " table {table}. Redshift ignores the case of a column name, so columns"
        " whose names differ only in case cannot be told apart",
    )  # merge: ambiguous case-insensitive match
