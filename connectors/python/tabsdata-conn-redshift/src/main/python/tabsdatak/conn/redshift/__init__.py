#
# Copyright 2026 Tabsdata Inc.
#

"""Amazon Redshift connector -- public API.

Four classes, imported from `tabsdatak.conn.redshift`:

* `RedshiftDestConn` -- the connection: the `host` / `port` of a
  provisioned cluster or a serverless workgroup, a `database`,
  credentials and the `staging` S3 location.
* `RedshiftDest` -- the `@subscriber` destination: a list of target
  `tables`, one output slot per table. A write lands parquet files in the
  staging location and has Redshift load them with `COPY` (no row-by-row
  inserts).
* `S3Location` -- the `staging` area the destination lands parquet in.
* `MergeCfg` -- how `RedshiftDest(if_table_exists="merge")` matches
  incoming rows onto the target table.

Redshift is destination-only -- there is no `RedshiftSrc`. The connection
(with credentials) is registered on a collection, not passed to a
decorator; the runtime resolves it at run time. A flow function only
references `RedshiftDest`.

The connection logs in through IAM, with an AWS access key, to a
provisioned cluster or a serverless workgroup; `RedshiftDestConn` lists
the permissions a write needs in AWS and in the database.

Examples:
    .. code-block:: python

        @subscriber(
            destination=RedshiftDest(tables=["cap_rows"], if_table_exists="replace"),
            input_tables=["mycoll/cities"],
        )
        def publish(rows: TableFrameSpec) -> TableFrameSpec:
            return rows
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Any, Literal, TypeAlias

# noinspection PyProtectedMember
import tabsdatak._api as _api

# noinspection PyProtectedMember
from tabsdatak.api import (
    Dest,
    StrOrSecretSpec,
)

# noinspection PyProtectedMember
from tabsdatak.conn.common import _validation as _common_validation

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._merge import MergeCfg as SqlMergeCfg

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._schema.matrix import Resolution, resolve_dest

# noinspection PyProtectedMember
from tabsdatak.conn.common.sql._watermark import validate_watermark_column

# noinspection PyProtectedMember
from tabsdatak.conn.common.types import (
    AwsAccessSecretKey,
    AwsRegionSpec,
    CfgSpec,
    CloudRelativePathSpec,
    EntityWhitelistSpec,
    HostSpec,
    PortSpec,
    S3BucketSpec,
    _convert,
)

# noinspection PyProtectedMember
from tabsdatak.conn.redshift import _cfg, _validation
from tabsdatak.conn.redshift.error import RedshiftErrorCode
from tabsdatak.spi import Conn

# --- Type aliases ----------------------------------------------------

CredentialsSpec: TypeAlias = AwsAccessSecretKey
"""The credential type for Redshift connections: `AwsAccessSecretKey`, the
access key of an IAM identity allowed to request temporary database
credentials."""

IdentifierSpec: TypeAlias = Annotated[
    StrOrSecretSpec,
    _validation.IDENTIFIER_VALIDATION,
]
CopyRoleSpec: TypeAlias = Annotated[
    StrOrSecretSpec,
    _validation.COPY_ROLE_VALIDATION,
]
"""The IAM role a `COPY` reads the staged files with: its ARN, or
`default` for the default role of the cluster or namespace."""
RedshiftTableNameSpec: TypeAlias = Annotated[
    str,
    _validation.REDSHIFT_TABLE_FQN_VALIDATION,
]
RedshiftTableNamesSpec: TypeAlias = Annotated[
    list[RedshiftTableNameSpec], _validation.REDSHIFT_DISTINCT_TABLES_VALIDATION
]
"""A list of Redshift table names (see `RedshiftTableNameSpec`), each at most
once: names that differ only in quoting or in case (Redshift lower-cases
every name) are the same table."""
IfTableExistsSpec: TypeAlias = Literal["append", "replace", "merge"]
SchemaEvolutionSpec: TypeAlias = Literal["strict", "update"]

# A column is a single Redshift identifier, so a dotted value is rejected
# instead of being read as a qualified reference.
RedshiftColumnSpec: TypeAlias = Annotated[str, _validation.COLUMN_VALIDATION]
MergeColumnSpec: TypeAlias = RedshiftColumnSpec
MergeColumnsSpec: TypeAlias = list[RedshiftColumnSpec]


# --- RedshiftDest.dest_cfg keys --------------------------------------
DestCfgKey: TypeAlias = Literal[
    "redshift.logging_level",
    "redshift.staging_file_mb",
    "redshift.case_sensitive_identifiers",
    "redshift.merge_mode",
]

DestCfgSpec: TypeAlias = Annotated[
    Mapping[DestCfgKey, Any], _common_validation.CONN_CFG_VALIDATION
]


# --- Staging location ------------------------------------------------


@_api.dataclass(RedshiftErrorCode.REDSHIFT_7, kw_only=True)
class S3Location(_api.DescriptorBase):
    """S3 staging area for `RedshiftDest`.

    :categories: destination

    The plugin lands parquet files and a manifest listing them in this
    bucket, with the connection's own credentials, and Redshift loads the
    manifest with `COPY`.

    Args:
        bucket: A valid S3 bucket name.
        region: The AWS region of the bucket, e.g. `us-east-1`. It must be
            the region of the Redshift warehouse too: Redshift loads parquet
            only from a bucket in its own region. A write checks both before
            it stages anything.
        base_path: Object-key prefix from the bucket root; starts with
            `/`, has no trailing `/` and no empty segments (`//`)
            (the leading `/` is trimmed when forming the key).
            Defaults to `/`.
    """

    __kind__ = "redshiftS3Location"
    bucket: S3BucketSpec
    region: AwsRegionSpec
    base_path: CloudRelativePathSpec = "/"

    def _bucket(self) -> str:
        return _convert(self.bucket, str)

    def _region(self) -> str:
        return _convert(self.region, str)

    def _base_path(self) -> str:
        return _convert(self.base_path, str)


# --- Merge -----------------------------------------------------------


@_api.dataclass(RedshiftErrorCode.REDSHIFT_8, kw_only=True)
class MergeCfg(_api.DescriptorBase):
    """How `if_table_exists="merge"` matches incoming rows onto a target table.

    :categories: destination

    The Redshift spelling of the shared `MergeCfg`: the connector loads the
    incoming parquet into a session-scoped temporary table, then applies it to
    the target.

    Columns are named the way the target stores them, lower-cased: Redshift
    ignores the case of a name, quoted or not, so `on=["Order_Id"]` hits
    `order_id`. With `dest_cfg["redshift.case_sensitive_identifiers"]` on, a
    double-quoted name keeps its case.

    Every incoming row carries a marker in `op_column` saying what to do with
    it:

    * `'i'` -- insert the row, if it matches no key.
    * `'u'` -- update the row it matches.
    * `'d'` -- delete the row it matches.
    * `'l'` -- load: the table is reloaded from the rows that follow.
    * `'t'` -- truncate: the table is emptied.

    That is what `dest_cfg={"redshift.merge_mode": "sql"}` does. Under the
    default, `"redshift"`, inserts and updates are one: a row marked `'i'`
    whose key the target already holds updates that row, and a row marked
    `'u'` whose key it does not hold is inserted.

    A load or truncate row carries no data of its own -- its other columns are
    null -- and resets the table at its position: the changes ahead of it in the
    batch are void, and the target's rows are replaced by what the batch holds
    after it. A flow between a CDC stream and this destination has to pass
    these rows through.

    The marker is lower-cased before it is compared, so a feed emitting `'I'` /
    `'U'` / `'D'` works as well as one emitting lower case. A row with any
    other marker is passed over.

    An update writes every column both sides share except the keys, which are
    what the row matched on; an insert writes those and the keys. Columns the
    target has and the incoming data does not keep their value on an update and
    take a NULL on an insert.

    The idempotency watermark is named on the destination rather than here --
    see `RedshiftDest.watermark_column`.

    Args:
        on: The key columns rows are matched by, joined with `AND`. Must be
            present on both sides. Each is a Redshift column identifier --
            unquoted, or double-quoted for a special-char name.
        op_column: The column holding each row's `i` / `u` / `d` / `l` /
            `t` marker. Read to decide each row's fate and never written, so the
            target does not need the column and will not gain it.

    Examples:
        A CDC feed whose `op` column says what to do with each row:

        .. code-block:: python

            MergeCfg(on=["order_id", "customer_id"], op_column="op")
    """

    __kind__ = "redshiftMergeCfg"

    on: MergeColumnsSpec
    op_column: MergeColumnSpec

    def _keys(self, case_sensitive: bool = False) -> list[str]:
        return [_validation.column_key(name, case_sensitive) for name in self.on]

    def _op_column(self, case_sensitive: bool = False) -> str:
        return _validation.column_key(self.op_column, case_sensitive)

    def _sql_merge_cfg(self, case_sensitive: bool = False) -> SqlMergeCfg:
        """This config in the dialect-neutral form the shared merge logic
        reads, with every name in the form Redshift stores it under."""
        return SqlMergeCfg(
            on=self._keys(case_sensitive), op_column=self._op_column(case_sensitive)
        )

    def validate(self) -> None:
        """Field validation, delegated to the shared config: `on` names at
        least one key and `op_column` does not collide with one of them as
        written. `RedshiftDest.validate` holds them to the case rule of the
        destination's session.

        Called by the framework; raises `SqlCommonValidateException`.
        """
        self._sql_merge_cfg(case_sensitive=True).validate()


MergeCfgSpec: TypeAlias = list[MergeCfg]
"""One `MergeCfg` per entry in `RedshiftDest.tables`, in the same order."""


# --- Connection ------------------------------------------------------


@_api.dataclass(RedshiftErrorCode.REDSHIFT_1, kw_only=True)
class RedshiftDestConn(Conn):
    """Amazon Redshift connection, to a provisioned cluster or a serverless
    workgroup.

    :categories: destination

    Registered on a collection; the runtime resolves it and hands it to
    the plugin at run time. Each string field accepts a plain string or
    a `Secret`.

    The session logs in with temporary database credentials that the driver
    requests from AWS with `credentials`, so no database password is kept.
    The same access key stages the files in S3.

    A host ending in `.redshift-serverless.amazonaws.com` is a serverless
    workgroup, and any other a provisioned cluster. A workgroup behind a
    custom domain name or a VPC endpoint says so in
    `conn_cfg={"redshift_connector.is_serverless": True}`, with
    `redshift_connector.serverless_work_group` and
    `redshift_connector.serverless_acct_id` naming it.

    Permissions:
        Three identities take part in a write.

        The IAM identity of `credentials` needs:

        - `redshift:GetClusterCredentials` on the `dbuser:<cluster>/<db_user>`
          and `dbname:<cluster>/<database>` resources of a provisioned
          cluster; or `redshift-serverless:GetCredentials` on a serverless
          workgroup.
        - `s3:PutObject` and `s3:DeleteObject` on the objects under the
          staging `base_path`, and `s3:ListBucket` on the bucket.

        The database user the session becomes -- `db_user` on a provisioned
        cluster, the database user of the IAM identity on a serverless
        workgroup -- needs:

        - `USAGE` on the schema, and `CREATE` on it to create a missing
          table.
        - `TEMPORARY` on the database: a merge, and a load into a table
          whose columns are not the batch's, go through a temporary table.
        - `SELECT`, `INSERT`, `UPDATE` and `DELETE` on a target table it did
          not create; `TRUNCATE` for a replace with `transactional=False`;
          and to own the table, or be a superuser, for
          `schema_evolution="update"` and for a `watermark_column`, which
          alter it.

        The IAM role in `copy_role`, which Redshift reads the staged files
        with, has to be attached to the cluster or the namespace and needs
        `s3:ListBucket` on the bucket and `s3:GetObject` on the objects under
        the staging `base_path`. No access key is ever written into a
        statement.

    Args:
        host: The endpoint of the cluster or workgroup.
        port: The port, 1-65535. Defaults to `"5439"`.
        database: The database to connect to, which is the one written to.
            It must already exist.
        credentials: The access key of the IAM identity the temporary
            database credentials are requested with, and the files are
            staged with.
        staging: The `S3Location` where parquet is staged before it is
            loaded. Each subscriber stages in a folder of its own,
            `<base_path>/<function id>/`, the files of a table as
            `<transaction id>_<n>_<part>.parquet` beside a
            `<transaction id>_<n>.manifest` listing them, and empties that
            folder before and after every load; nothing else under
            `base_path` is touched.
        schema: The schema of a table named without one (a Redshift
            identifier). Defaults to `"public"`. It must already exist.
        copy_role: The IAM role Redshift reads the staged files with: its
            ARN, or `"default"` for the default role of the cluster or
            namespace.
        cluster_identifier: The identifier of the cluster. Required for a
            provisioned cluster; not used for a serverless workgroup.
        db_user: The database user the session logs in as. Required for a
            provisioned cluster; not used for a serverless workgroup, where
            the database user is the IAM identity's.
        entity_whitelist: Optional list of regex patterns narrowing
            which tables the connector considers; `None` (the default)
            filters nothing.
        conn_cfg: Optional connector-config dict (see `CfgSpec`). A key is
            forwarded, without its prefix, to the library the prefix names:
            `redshift_connector.<name>` is a keyword of
            `redshift_connector.connect` (`timeout`, `sslmode`,
            `tcp_keepalive`, `application_name`, `session_token`,
            `is_serverless`, ...); `boto3.<name>` a keyword of the S3 client
            (`endpoint_url`, `verify`, `aws_session_token`, ...); and
            `botocore.<name>` a keyword of the client's
            `botocore.config.Config` (`retries`, `connect_timeout`,
            `read_timeout`, `max_pool_connections`, `proxies`, ...). A key
            with any other prefix, or one the connector sets itself (from
            the fields above, and `redshift_connector.max_prepared_statements`),
            is refused.

    Examples:
        A provisioned cluster, named with its identifier and the database
        user to log in as:

        .. code-block:: python

            RedshiftDestConn(
                host="warehouse.abc123.us-east-1.redshift.amazonaws.com",
                database="analytics",
                credentials=AwsAccessSecretKey(
                    access_key_id=Secret("key"),
                    secret_access_key=Secret("secret"),
                ),
                cluster_identifier="warehouse",
                db_user="loader",
                staging=S3Location(
                    bucket="staging-bucket",
                    region="us-east-1",
                    base_path="/tabsdata",
                ),
                copy_role="arn:aws:iam::123456789012:role/redshift-copy",
                conn_cfg={
                    "redshift_connector.timeout": 30,
                    "botocore.retries": {"max_attempts": 10, "mode": "adaptive"},
                },
            )

        A serverless workgroup, which takes neither:

        .. code-block:: python

            RedshiftDestConn(
                host="wg.123456789012.us-east-1.redshift-serverless.amazonaws.com",
                database="analytics",
                credentials=AwsAccessSecretKey(
                    access_key_id=Secret("key"),
                    secret_access_key=Secret("secret"),
                ),
                staging=S3Location(bucket="staging-bucket", region="us-east-1"),
                copy_role="default",
            )
    """

    host: HostSpec
    port: PortSpec = "5439"
    database: IdentifierSpec
    credentials: CredentialsSpec
    staging: S3Location
    schema: IdentifierSpec = "public"
    copy_role: CopyRoleSpec
    cluster_identifier: StrOrSecretSpec | None = None
    db_user: StrOrSecretSpec | None = None
    entity_whitelist: EntityWhitelistSpec | None = None
    conn_cfg: CfgSpec | None = None

    def _host(self) -> str:
        return _convert(self.host, str)

    def _port(self) -> int:
        return _convert(self.port, int)

    def _database(self) -> str:
        return _validation.column_key(_convert(self.database, str))

    def _schema(self, case_sensitive: bool = False) -> str:
        return _validation.column_key(_convert(self.schema, str), case_sensitive)

    def _copy_role(self) -> str:
        return _convert(self.copy_role, str)

    def _cluster_identifier(self) -> str | None:
        if self.cluster_identifier is None:
            return None
        return _convert(self.cluster_identifier, str)

    def _db_user(self) -> str | None:
        return None if self.db_user is None else _convert(self.db_user, str)

    def validate(self) -> None:
        """Cross-field validation: every `conn_cfg` key names a library and
        no value the connector sets.

        Called by the framework; raises `RedshiftValidateException`.
        """
        for key in self.conn_cfg or {}:
            prefix = next(
                (p for p in _cfg.CONN_CFG_PREFIXES if key.startswith(p)), None
            )
            if prefix is None or key == prefix:
                raise RedshiftErrorCode.REDSHIFT_13.exception(
                    key=key,
                    prefixes=", ".join(repr(p) for p in _cfg.CONN_CFG_PREFIXES),
                )
            if key.removeprefix(prefix) in _cfg.RESERVED[prefix]:
                raise RedshiftErrorCode.REDSHIFT_14.exception(key=key)


# --- Destination -----------------------------------------------------


@_api.dataclass(RedshiftErrorCode.REDSHIFT_2, kw_only=True)
class RedshiftDest(Dest):
    """Amazon Redshift destination for `@subscriber` -- one output slot per
    table.

    :categories: destination

    A missing table is created on the first write, with no distribution or
    sort key, every column nullable and every text column a
    `VARCHAR(65535)`. To get keys, encodings, narrower columns or
    constraints, create the table before the first run: the connector writes
    an existing table by column name and never recreates it.
    `if_table_exists` applies to every table in `tables`; to replace some
    tables and append to others, use two subscribers.

    Args:
        tables: Target table names (non-empty), one write slot per
            entry. Each is a 1- or 2-part name (`table` or
            `schema.table`); double-quote a part for special characters.
            Redshift lower-cases every name, unless
            `redshift.case_sensitive_identifiers` is on.
        if_table_exists: `"append"` (the default) adds rows; `"replace"`
            deletes the table's rows and loads the batch in their place,
            keeping the table, its definition, its grants and the views over
            it; `"merge"` applies the batch to the target by the keys in
            `merge_cfg`, updating, deleting or inserting each row. A slot
            returned as `None` leaves its table as it is.
        schema_evolution: What a write does when the batch's columns differ from
            the table's. `"strict"` (the default) refuses a batch with a column
            the table lacks or a wider type; `"update"` adds the column and
            lengthens a `VARCHAR` the batch has outgrown, and refuses a change
            Redshift cannot make, which is every other change of type. Under
            either, a column whose type differs from the batch's is left as
            it is when every value of the batch fits it. A column the batch
            lacks is written NULL either way, and a merge keeps its stored
            value in the rows it updates.
        merge_cfg: Required by -- and only valid with --
            `if_table_exists="merge"`: how incoming rows are matched
            onto existing ones. A list, one entry per table in `tables` and
            in the same order -- a single table takes a one-entry list.
        watermark_column: An optional column stamped with the id of the trx the
            write belongs to, making the write idempotent: a rerun that finds
            the target already carrying this trx's id writes nothing rather than
            applying the same batch twice. Every table in `tables` is stamped in
            the same column. The target gains the column under either
            `schema_evolution` setting, and rows written before it existed keep
            a NULL there. A replace is refused it, having nothing to make
            idempotent.
        transactional: `True` (the default) writes every table of the
            subscriber in one transaction: readers see the tables as they
            were until all of them are written, and a write that fails
            leaves every one as it was, a table or a column it created
            included. `False` commits each statement as it runs, so a
            failure leaves the tables written so far written, and a replace
            empties its table with a `TRUNCATE`, which is faster than
            deleting the rows and frees their space at once, but shows
            readers the empty table until the batch is loaded and leaves it
            empty if the load fails.
        dest_cfg: Optional connector config. Supported keys:
            `redshift.logging_level`, and `redshift.staging_file_mb`, the
            size a staged parquet file is closed at, in megabytes
            (100 by default, 1024 at most). Redshift loads the files of a
            table in parallel, so several files load faster than one, and it
            takes a parquet file under 128 MB whole. And
            `redshift.case_sensitive_identifiers`, `False` by default, which
            the write sets the session's `enable_case_sensitive_identifier`
            to, whatever the user's or the database's own default is. With
            `False` every table and column name is lower-cased, so names
            that differ only in case are one. With `True` a column of the
            batch keeps the case it has, and so does a double-quoted table,
            schema, merge column or watermark column; a name written
            without quotes is lower-cased either way. And
            `redshift.merge_mode`, how a merge writes the rows marked `'i'`
            and `'u'`. `"redshift"` (the default) runs one `MERGE`, as AWS
            recommends, in which the two markers are one: a row is updated
            when its key is in the table and inserted when it is not,
            whichever marker it carries. `"sql"` runs an `UPDATE` and an
            `INSERT` instead, so an `'i'` whose key is already in the table
            and a `'u'` whose key is not are passed over, as on the other
            destinations. Either way the rows marked `'d'` are deleted by a
            statement of their own.

    Schema evolution:
        What each written `schema_evolution`, and engine, resolves to
        per `if_table_exists`; registration refuses every INVALID and
        PLANNED combination and reports the one it resolves:

        .. code-block:: text

            +----------------+----------------+----------------+----------------+
            |                | append         | replace        | merge          |
            +----------------+----------------+----------------+----------------+
            | engine         | iceberg        | iceberg        | iceberg        |
            | left out       | strict         | strict         | strict         |
            | strict         | strict         | strict         | strict         |
            | update         | update/iceberg | update/iceberg | update/iceberg |
            | update+iceberg | INVALID        | INVALID        | INVALID        |
            | other engine   | INVALID        | INVALID        | INVALID        |
            +----------------+----------------+----------------+----------------+

            [3] Strict refuses a wider type unless its values fit, as on every
                other destination.

        A new column is added inside the write's transaction. Lengthening a
        `VARCHAR` is not: Redshift alters a column's type only outside a
        transaction, so the column stays lengthened when the write fails.

    Note:
        Redshift stores a timestamp to the microsecond, so nanoseconds are cut
        off. Redshift cannot load a time of day from parquet, so a `Time`
        column becomes a `TIMESTAMP` on the sentinel date **1970-01-01**
        (`09:30:15` reads back as `1970-01-01 09:30:15`). An unsigned
        integer lands in the next wider signed type (`UInt64` in a
        `DECIMAL(20, 0)`), an `Int8` in a `SMALLINT`, a `Duration` in a
        `BIGINT` counting microseconds, `Binary` in a `VARBYTE`, and a list or
        a struct in a `SUPER`, as JSON. A text value longer than 65535 bytes
        fails the load.

    Examples:
        Append rows to a table -- the default disposition, which
        accumulates across runs:

        .. code-block:: python

            @subscriber(
                destination=RedshiftDest(tables=["cap_append"]),
                input_tables=["caps_input/cap_rows@NEW"],
            )
            def load_append(rows: TableFramesSpec) -> TableFrameSpec:
                return concat(rows)

        Replace a table with each run's rows:

        .. code-block:: python

            @subscriber(
                destination=RedshiftDest(
                    tables=["cap_replace"],
                    if_table_exists="replace",
                ),
                input_tables=["caps_input/cap_rows"],
            )
            def out_replace(rows: TableFrameSpec) -> TableFrameSpec:
                return rows

        Apply a CDC feed by key, adding the columns the feed gains:

        .. code-block:: python

            @subscriber(
                destination=RedshiftDest(
                    tables=["cap_merge"],
                    if_table_exists="merge",
                    merge_cfg=[MergeCfg(on=["cap_id"], op_column="op")],
                    schema_evolution="update",
                ),
                input_tables=["caps_input/cap_changes@NEW"],
            )
            def load_merge(changes: TableFramesSpec) -> TableFrameSpec:
                return concat(changes)

        Two tables written by one subscriber, in one transaction, so readers
        never see one replaced and the other not:

        .. code-block:: python

            @subscriber(
                destination=RedshiftDest(
                    tables=["sales.orders", "sales.order_lines"],
                    if_table_exists="replace",
                ),
                input_tables=["shop/orders", "shop/order_lines"],
            )
            def out_orders(orders: TableFrameSpec, lines: TableFrameSpec):
                return orders, lines

        A large replace that trades the transaction for a `TRUNCATE`, with
        smaller staged files:

        .. code-block:: python

            @subscriber(
                destination=RedshiftDest(
                    tables=["events"],
                    if_table_exists="replace",
                    transactional=False,
                    dest_cfg={"redshift.staging_file_mb": 32},
                ),
                input_tables=["logs/events"],
            )
            def out_events(events: TableFrameSpec) -> TableFrameSpec:
                return events
    """

    tables: RedshiftTableNamesSpec
    if_table_exists: IfTableExistsSpec = "append"
    schema_evolution: SchemaEvolutionSpec = "strict"
    merge_cfg: MergeCfgSpec | None = None
    watermark_column: RedshiftColumnSpec | None = None
    transactional: bool = True
    dest_cfg: DestCfgSpec | None = None

    def _merge_cfgs(self) -> list[MergeCfg] | None:
        """One `MergeCfg` per entry in `tables`, or `None` outside merge mode."""
        if self.merge_cfg is None:
            return None
        return list(self.merge_cfg)

    def _case_sensitive(self) -> bool:
        return (self.dest_cfg or {}).get("redshift.case_sensitive_identifiers", False)

    def _watermark_column(self) -> str | None:
        """The watermark column's stored form, or `None`."""
        if self.watermark_column is None:
            return None
        return _validation.column_key(self.watermark_column, self._case_sensitive())

    def _staging_file_mb(self) -> int:
        return (self.dest_cfg or {}).get(
            "redshift.staging_file_mb", _cfg.STAGING_FILE_MB_DEFAULT
        )

    def _merge_mode(self) -> str:
        return (self.dest_cfg or {}).get("redshift.merge_mode", _cfg.MERGE_MODE_DEFAULT)

    def validate(self) -> None:
        """Cross-field validation: `tables` is non-empty, `merge_cfg` and
        `if_table_exists="merge"` require each other, a list of configs lines
        up with `tables`, `watermark_column` is not a replace's to name, the
        `dest_cfg` values are ones the destination takes, and the disposition
        and policy form a combination the destination offers.

        Called by the framework; raises `RedshiftValidateException`.
        """
        if not self.tables:
            raise RedshiftErrorCode.REDSHIFT_3.exception()
        merging = self.if_table_exists == "merge"
        if merging and self.merge_cfg is None:
            raise RedshiftErrorCode.REDSHIFT_15.exception()
        if not merging and self.merge_cfg is not None:
            raise RedshiftErrorCode.REDSHIFT_16.exception(
                if_table_exists=self.if_table_exists
            )
        if self.merge_cfg is not None and len(self.merge_cfg) != len(self.tables):
            raise RedshiftErrorCode.REDSHIFT_17.exception(
                cfgs=len(self.merge_cfg), tables=len(self.tables)
            )
        if self.watermark_column is not None and self.if_table_exists == "replace":
            raise RedshiftErrorCode.REDSHIFT_18.exception()
        case_sensitive = self._case_sensitive()
        if not isinstance(case_sensitive, bool):
            raise RedshiftErrorCode.REDSHIFT_29.exception(
                key="redshift.case_sensitive_identifiers", value=case_sensitive
            )
        merge_mode = self._merge_mode()
        if merge_mode not in _cfg.MERGE_MODES:
            raise RedshiftErrorCode.REDSHIFT_31.exception(
                key="redshift.merge_mode",
                allowed=", ".join(repr(mode) for mode in _cfg.MERGE_MODES),
                value=merge_mode,
            )
        seen: dict[tuple[str, ...], str] = {}
        for table in self.tables:
            first = seen.setdefault(_validation.table_key(table, case_sensitive), table)
            if first is not table:
                raise RedshiftErrorCode.REDSHIFT_30.exception(value=table, first=first)
        for cfg in self._merge_cfgs() or []:
            merge = cfg._sql_merge_cfg(case_sensitive)
            merge.validate()
            validate_watermark_column(merge, self._watermark_column())
        size = self._staging_file_mb()
        if (
            isinstance(size, bool)
            or not isinstance(size, int)
            or not 1 <= size <= _cfg.STAGING_FILE_MB_LIMIT
        ):
            raise RedshiftErrorCode.REDSHIFT_19.exception(
                key="redshift.staging_file_mb",
                limit=_cfg.STAGING_FILE_MB_LIMIT,
                value=size,
            )
        # Last, so a destination malformed in a more basic way reports that.
        self._evolution()

    def _evolution(self) -> Resolution:
        """The disposition, policy and engine a write applies, resolved
        against the schema evolution matrix."""
        return resolve_dest("redshift", self)

    def _materialized(self) -> dict[str, str]:
        return self._evolution().options()
