<!--
Copyright 2026 Tabsdata Inc.
-->

# Amazon Redshift connector: brief for the user guide

Source material for the Redshift page of the user guide
(`docs.tabsdata.com/guide/connectors/redshift`). It follows the order of the
Snowflake, BigQuery and ClickHouse pages, so each section below maps to a
section of the page. The reference for every field is the docstrings in
`tabsdatak/conn/redshift/__init__.py`.

**Status.** The connector's integration tests pass against a real
provisioned cluster, and run against a serverless workgroup too. Statements
still marked *(to confirm)* have not been checked against a real warehouse;
do not publish them as fact before they are.

## What the connector is

- Destination only. There is no `RedshiftSrc`.
- Classes, all imported from `tabsdatak.conn.redshift`: `RedshiftDest` (the
  subscriber destination), `RedshiftDestConn` (the connection), `S3Location`
  (the staging area inside the connection), `MergeCfg` (for merges).
- Connector type: `redshift-bulk-out`.
- Works with both a provisioned cluster and a serverless workgroup.
- How a write works: Tabsdata writes the table as parquet files into an S3
  bucket, then Redshift loads them with `COPY`. Nothing is inserted row by
  row.

Suggested opener, in the style of the other pages: "The Amazon Redshift
connector lets Tabsdata write tables into Amazon Redshift."

## Prerequisites

- The cluster or workgroup endpoint is reachable from Tabsdata.
- The database and the schema exist. The connector creates tables only.
- An S3 bucket for staging exists **in the same AWS region as the
  warehouse**. Redshift loads parquet only from a bucket in its own region.
  The connector checks this before it uploads anything and fails with a
  clear error if the regions differ.
- An AWS access key (access key id and secret) for an IAM user or role. The
  one key is used for both the Redshift login and the staging bucket.
- An IAM role attached to the cluster (provisioned) or the namespace
  (serverless) that Redshift uses to read the staged files.
- The permissions in the next section.

## Permissions

Three identities take part. This is the part readers most often get wrong,
so it deserves its own section or a table.

### 1. The IAM identity of the access key

Redshift login:

| Target | Action | Resource |
|---|---|---|
| Provisioned | `redshift:GetClusterCredentials` | `arn:aws:redshift:<region>:<account>:dbuser:<cluster>/<db_user>` |
| Provisioned | `redshift:GetClusterCredentials` | `arn:aws:redshift:<region>:<account>:dbname:<cluster>/<database>` |
| Serverless | `redshift-serverless:GetCredentials` | the workgroup |

Staging:

| Action | Resource | Needed for |
|---|---|---|
| `s3:PutObject` | `arn:aws:s3:::<bucket>/<base_path>/*` | uploading the files and the manifest |
| `s3:DeleteObject` | `arn:aws:s3:::<bucket>/<base_path>/*` | cleaning the staging folder |
| `s3:ListBucket` | `arn:aws:s3:::<bucket>` | listing the folder to clean it, and the region check |

A minimal policy for a provisioned cluster:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "redshift:GetClusterCredentials",
      "Resource": [
        "arn:aws:redshift:REGION:ACCOUNT:dbuser:CLUSTER/DB_USER",
        "arn:aws:redshift:REGION:ACCOUNT:dbname:CLUSTER/DATABASE"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::BUCKET/BASE_PATH/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET"
    }
  ]
}
```

For serverless, replace the first statement with
`redshift-serverless:GetCredentials` on the workgroup.

### 2. The database user

Who it is:

- Provisioned: the user named in `db_user`. It must already exist.
- Serverless: the database user Redshift maps the IAM identity to,
  `IAM:<IAM user name>` (for example `IAM:loader@example.com`). The user
  cannot choose it, and Redshift creates it at the identity's first sign-in,
  so the grants below can only be given after one sign-in.

What it needs *(to confirm against a real cluster)*:

| Privilege | Needed for |
|---|---|
| `USAGE` on the schema | every write |
| `CREATE` on the schema | creating a table that does not exist |
| `TEMPORARY` on the database | merges, and loads into a table whose columns are not exactly the batch's |
| `SELECT`, `INSERT` on the table | every write |
| `DELETE` on the table | `replace`, and `merge` |
| `UPDATE` on the table | `merge` |
| `TRUNCATE` on the table | `replace` with `transactional=False` |
| Ownership of the table (or superuser) | `schema_evolution="update"` and `watermark_column`, which alter the table |

A table the connector creates is owned by this user, so the table-level
rows only matter for tables created beforehand by someone else.

### 3. The COPY role

The IAM role named in `copy_role`. Redshift itself assumes it to read the
staged files.

- It must be attached to the cluster or the namespace.
- It needs `s3:ListBucket` on the bucket and `s3:GetObject` on the objects
  under the staging path. The AWS managed policy `AmazonS3ReadOnlyAccess`
  covers it.
- `copy_role` is required. The connector never writes an access key into a
  SQL statement.

## Subscriber

Example for the page, same shape as the other connectors:

```python
import tabsdatak.api as td
from tabsdatak.conn.redshift import RedshiftDest


@td.subscriber(
    destination=RedshiftDest(tables=["orders"]),
    input_tables=["orders"],
)
def write_orders(orders):
    return orders
```

*(Use whatever import style the other connector pages use; the snippet above
is only the shape.)*

Signature:

- `tables` (required)
- `if_table_exists` (optional, default `"append"`)
- `schema_evolution` (optional, default `"strict"`)
- `merge_cfg` (required with `if_table_exists="merge"`, invalid otherwise)
- `watermark_column` (optional)
- `transactional` (optional, default `True`)
- `dest_cfg` (optional)

## Function config parameters

### tables

- A non-empty list, one table per value the function returns, in order.
- Each name is `table` or `schema.table`. A name without a schema uses the
  connection's `schema` (default `public`). There is no three-part name: a
  write always goes to the connection's database.
- Double-quote a part that has special characters: `'"my table"'`.
- Redshift lower-cases every name, quoted or not, so `Orders`, `orders` and
  `"ORDERS"` are the same table, and naming the same table twice is refused
  at registration. See `redshift.case_sensitive_identifiers` under
  `dest_cfg` for the exception.

### if_table_exists

Applies to every table in `tables`. To replace some and append to others,
use two subscribers.

- `"append"` (default): adds the rows.
- `"replace"`: deletes the table's rows and loads the new ones. The table
  itself is kept, with its definition, its grants and the views over it.
- `"merge"`: applies a change feed by key, inserting, updating or deleting
  each row. Needs `merge_cfg`. Link to the SQL merge page.

A table that does not exist is created on the first write:

- No distribution key and no sort key.
- Every column nullable.
- Every text column `VARCHAR(65535)`.

To get keys, encodings, narrower columns or constraints, the reader creates
the table before the first run. The connector writes an existing table by
column name and never recreates it.

### schema_evolution

What happens when the batch's columns differ from the table's.

- `"strict"` (default): a batch with a column the table lacks is refused
  (`SQL_COMMON_10`).
- `"update"`: a new column is added, and a `VARCHAR` column too short for
  the batch is lengthened to `VARCHAR(65535)`.

Under both:

- A column the table has and the batch lacks is written as NULL (a merge
  keeps the stored value in the rows it updates).
- A column is never dropped, narrowed or reordered.
- When the batch's type is wider than the column's (for example a 64-bit
  integer into an `INTEGER` column), the write goes ahead if every value in
  the batch fits the column, and is refused if one does not.

Worth stating plainly, because it differs from ClickHouse: Redshift can only
change the length of a `VARCHAR`. No other type is ever widened, under
either setting.

One caveat for `"update"`: lengthening a `VARCHAR` happens before the
write's transaction, because Redshift refuses it inside one. If the write
then fails, the column stays lengthened. A new column is added inside the
transaction and is rolled back with it.

### merge_cfg

A list of `MergeCfg`, one per table in `tables`, in the same order.

```python
from tabsdatak.conn.redshift import MergeCfg, RedshiftDest

RedshiftDest(
    tables=["customers"],
    if_table_exists="merge",
    merge_cfg=[MergeCfg(on=["customer_id"], op_column="op")],
)
```

- `on`: the key columns. They must be in both the batch and the table.
- `op_column`: the column holding each row's marker: `i` insert, `u`
  update, `d` delete, `l` load (reload the table from the rows that
  follow), `t` truncate. Upper or lower case. It is read, never written, so
  the table does not get this column.

### watermark_column

Optional. Names a column that every written row is stamped in with the id
of the transaction that wrote it. A rerun of the same transaction finds the
stamp and writes nothing, so the write is idempotent.

- Works with `append` and `merge`. A `replace` refuses it.
- The table gains the column under either `schema_evolution` setting. Rows
  written before it existed keep NULL.

### transactional

- `True` (default): every table of the subscriber is written in one
  transaction. Readers see all the tables as they were until all are
  written, and a failed write leaves every table as it was, including a
  table or a column the write created.
- `False`: each statement commits as it runs. A failure leaves the tables
  written so far written. A `replace` empties the table with `TRUNCATE`,
  which is faster and frees the space at once, but readers see the empty
  table until the load finishes, and a failed load leaves it empty.

### dest_cfg

| Key | Default | Meaning |
|---|---|---|
| `redshift.logging_level` | error | Logging level of the connector and of the Redshift driver. |
| `redshift.staging_file_mb` | `100` | Size, in megabytes, a staged parquet file is closed at. 1 to 1024. Redshift loads a table's files in parallel, so several files load faster than one large one. |
| `redshift.case_sensitive_identifiers` | `False` | Whether names keep their case. See below. |
| `redshift.merge_mode` | `"redshift"` | How a merge writes inserts and updates: `"redshift"` or `"sql"`. See below. |

`redshift.case_sensitive_identifiers`: at the start of every write the
connector sets Redshift's `enable_case_sensitive_identifier` for its own
session to this value, whatever the user's or the database's default is.

- `False`: every table and column name is lower-cased. A batch column
  `OrderId` is the table's `orderid`. A batch with both `Id` and `ID` is
  refused, because they are one column.
- `True`: a batch column keeps its case, and so does a double-quoted table,
  schema, merge column or watermark column. A name written without quotes
  is still lower-cased, as Redshift does itself.

Warn the reader not to flip it on an existing destination: with `True` a
batch column `OrderId` no longer matches an existing `orderid` column.

`redshift.merge_mode`: how a merge writes the rows marked `i` and `u`. This
key is specific to Redshift, because Redshift's `MERGE` cannot tell an
insert from an update. Any other value is refused at registration
(`REDSHIFT_31`).

| Incoming row | `"redshift"` (default) | `"sql"` |
|---|---|---|
| `i`, key not in the table | inserted | inserted |
| `i`, key already in the table | row updated | skipped |
| `u`, key in the table | updated | updated |
| `u`, key not in the table | row inserted | skipped |
| `d` | deleted | deleted |

- `"redshift"` runs one `MERGE`, which is what AWS recommends.
- `"sql"` runs an `UPDATE` and an `INSERT` instead, and behaves exactly like
  a merge on Snowflake, BigQuery or Databricks.

The two only differ when the feed and the table disagree, for example after
a replayed batch.

## Write behavior

- One table per value the function returns, in order. A value returned as
  `None` leaves its table untouched.
- Each subscriber stages its files in a folder of its own:
  `<base_path>/<function id>/`. A table's files are
  `<transaction id>_<n>_<part>.parquet`, beside a
  `<transaction id>_<n>.manifest` that lists them.
- That folder is emptied before every write (of what a failed run left) and
  after every write, whether it succeeded or failed. Nothing else under
  `base_path` is touched, so several subscribers can share one `base_path`.
- A batch with no rows stages nothing. A `replace` with an empty batch
  empties the table.

### Schema evolution

The matrix, as on the other pages:

| `schema_evolution` | append | replace | merge |
|---|---|---|---|
| left out | strict | strict | strict |
| `"strict"` | strict | strict | strict |
| `"update"` | update | update | update |

The connector always evolves the table itself; there is no
`schema_evolution_engine` setting, and writing one is refused.

### Data types

| Tabsdata type | Redshift type | Note |
|---|---|---|
| Boolean | `BOOLEAN` | |
| Int8, Int16 | `SMALLINT` | Redshift has no one-byte integer. |
| Int32 | `INTEGER` | |
| Int64 | `BIGINT` | |
| UInt8 | `SMALLINT` | Unsigned integers land in the next wider signed type. |
| UInt16 | `INTEGER` | |
| UInt32 | `BIGINT` | |
| UInt64 | `DECIMAL(20,0)` | |
| Float32 | `REAL` | |
| Float64 | `DOUBLE PRECISION` | |
| Decimal(p, s) | `DECIMAL(p,s)` | Precision up to 38. |
| String, Categorical, Enum | `VARCHAR(65535)` | A value longer than 65535 bytes fails the load. |
| Binary | `VARBYTE(16777216)` | |
| Date | `DATE` | |
| Datetime | `TIMESTAMP` | Microseconds; nanoseconds are cut off. |
| Datetime with time zone | `TIMESTAMPTZ` | Microseconds. |
| Time | `TIMESTAMP` | Redshift cannot load a time of day from parquet, so it lands on the sentinel date 1970-01-01 (`09:30:15` reads back as `1970-01-01 09:30:15`), as on ClickHouse. |
| Duration | `BIGINT` | The count of microseconds. |
| List, Struct | `SUPER` | Loaded as JSON: `[1,2]`, `{"a":1}`. |

These are the types of a table the connector creates, and of a column it
adds. An existing table keeps its own types.

## Operational notes

- The bucket must be in the warehouse's region. The connector checks the
  bucket, and the endpoint name when it carries a region, before uploading.
- The connector does not connect to Redshift or S3 when the collection is
  created, only when a function runs.
- The login is through IAM: the driver asks AWS for temporary database
  credentials with the access key. No database password is stored anywhere.
- An S3 lifecycle rule on the staging path is a sensible safety net for
  files orphaned by a crash, though each run cleans up the previous one.
- Redshift constraints (primary key, unique) are not enforced by Redshift,
  so a merge relies on the keys in `merge_cfg`, not on a table constraint.
- Not there yet: automatic retry when Redshift aborts a transaction for a
  conflict with another writer. Such a run fails and can be rerun.

## Connection

Example file, `conn-redshift.yaml` *(confirm the exact shape with
`tdk connection template --type redshift-bulk-out`)*:

```yaml
kind: connectionDef
apiVersion: '1.0'
type: tabsdatak.conn.redshift:RedshiftDestConn
spec:
  host: warehouse.abc123.us-east-1.redshift.amazonaws.com
  database: analytics
  credentials:
    kind: awsAccessSecretKeyCredentials
    apiVersion: '1.0'
    type: tabsdatak.conn.common.types:AwsAccessSecretKey
    spec:
      access_key_id: $secret:AWS_ACCESS_KEY_ID
      secret_access_key: $secret:AWS_SECRET_ACCESS_KEY
  cluster_identifier: warehouse
  db_user: loader
  staging:
    kind: redshiftS3Location
    apiVersion: '1.0'
    type: tabsdatak.conn.redshift:S3Location
    spec:
      bucket: my-staging-bucket
      region: us-east-1
      base_path: /tabsdata
  copy_role: arn:aws:iam::123456789012:role/redshift-copy
```

For a serverless workgroup, the host ends in
`.redshift-serverless.amazonaws.com` and `cluster_identifier` and `db_user`
are left out.

Signature:

- `host` (required)
- `port` (optional, default `5439`)
- `database` (required)
- `credentials` (required)
- `staging` (required)
- `copy_role` (required)
- `schema` (optional, default `public`)
- `cluster_identifier` (provisioned only)
- `db_user` (provisioned only)
- `entity_whitelist` (optional)
- `conn_cfg` (optional)

### Create the collection

Same steps as the other destination connectors:

```
tdk connection template --type redshift-bulk-out
tdk connection validate ...
tdk collection create --name redshift_out ...
tdk fn register ...
```

### Connection config parameters

#### host, port and database

- `host`: the endpoint of the cluster or the workgroup.
- `port`: defaults to `5439`.
- `database`: the database to connect to, which is the one written to. It
  must exist.

The connector decides between provisioned and serverless from the host: a
host ending in `.redshift-serverless.amazonaws.com` is serverless, anything
else is provisioned. For a serverless workgroup behind a custom domain name
or a VPC endpoint, the reader says so in `conn_cfg`:

```yaml
conn_cfg:
  redshift_connector.is_serverless: true
  redshift_connector.serverless_work_group: my-workgroup
  redshift_connector.serverless_acct_id: '123456789012'
```

#### credentials

`AwsAccessSecretKey`: the access key id and the secret access key. This is
the only credential type; there is no user and password login. The key is
used for the Redshift login and for the staging bucket. See Permissions.

For temporary AWS credentials, the session token goes in `conn_cfg` twice,
once per library: `redshift_connector.session_token` and
`boto3.aws_session_token`.

#### cluster_identifier and db_user

- `cluster_identifier`: the identifier of the cluster.
- `db_user`: the database user the session logs in as.

Both are **required for a provisioned cluster**: without them the write
fails when it connects, with an error naming the missing field. Both are
**not used for a serverless workgroup**: if set, they are ignored and the
run logs a warning saying so.

#### staging

An `S3Location`:

| Field | Required | Meaning |
|---|---|---|
| `bucket` | yes | The staging bucket. |
| `region` | yes | The bucket's region, which must be the warehouse's region too. |
| `base_path` | no (default `/`) | Key prefix. Starts with `/`, no trailing `/`. |

It has no credentials of its own: the connection's access key is used.

#### copy_role

The IAM role Redshift reads the staged files with: its ARN
(`arn:aws:iam::<account>:role/<name>`), or `default` for the default role of
the cluster or the namespace. Required. See Permissions.

#### schema

The schema of a table named without one. Defaults to `public`. It must
exist.

#### entity_whitelist

Same as on the other connectors.

#### conn_cfg

Operational settings for the libraries the connector uses. A key starts
with the name of the library it is for, which is removed before the value
is passed on:

| Prefix | Passed to | Typical keys |
|---|---|---|
| `redshift_connector.` | the Redshift driver's `connect` | `timeout`, `sslmode`, `tcp_keepalive`, `application_name`, `session_token`, `is_serverless` |
| `boto3.` | the S3 client | `endpoint_url`, `verify`, `aws_session_token` |
| `botocore.` | the S3 client's `Config` | `retries`, `connect_timeout`, `read_timeout`, `max_pool_connections`, `proxies` |

Example:

```yaml
conn_cfg:
  redshift_connector.timeout: 30
  botocore.retries:
    max_attempts: 10
    mode: adaptive
```

A key with any other prefix is refused at registration. So is a key for a
value the connector sets itself: the connection's own fields (host, port,
database, the access key, region, `cluster_identifier`, `db_user`), and
`redshift_connector.max_prepared_statements`, which is always 0 because the
driver's statement cache can make a write hang after a DDL statement.

## Errors worth mentioning

| Code | When |
|---|---|
| `REDSHIFT_5` | The connection failed. |
| `REDSHIFT_6` | A statement or the load failed. |
| `REDSHIFT_11` | A provisioned cluster without `cluster_identifier` or `db_user`. |
| `REDSHIFT_20`, `REDSHIFT_21` | The bucket, or the endpoint, is not in the staging region. |
| `REDSHIFT_22` | The files could not be staged in S3. |
| `REDSHIFT_23` | A column type with no Redshift type. |
| `REDSHIFT_24` | Two batch columns whose names differ only in case. |
| `SQL_COMMON_10` | The batch does not match the table and `schema_evolution` does not allow the change. |
| `SQL_COMMON_11` | A combination of `if_table_exists` and `schema_evolution` the connector does not offer. |

## To confirm before publishing

1. The database privileges table. The test domains grant the user
   ownership of the schema, so they show the privileges are enough, not that
   they are the least needed; in particular what `ALTER TABLE` needs on a
   table someone else created.
2. The YAML shape, against `tdk connection template`.
3. Whether the page should link a subscriber walkthrough
   (`/tutorials/subscribers/redshift`), as the other pages do.
