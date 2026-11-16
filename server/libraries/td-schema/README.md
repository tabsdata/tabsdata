<!--
Copyright 2026 Tabsdata Inc.
-->

# td-schema — Tabsdata SQL Schema

The apiserver's PostgreSQL schema, built with [sea-query](https://docs.rs/sea-query):
the live schema, the deltas that upgrade a database to it, and the frozen
installs of earlier versions the upgrade tests start from.

## Directory layout

```
src/schema/
├── mod.rs              # module wiring + re-exports
├── source.rs           # SchemaSource trait + install/derived script builders
├── version.rs          # SchemaDelta trait
├── current/            # Live schema — the source of truth
│   ├── mod.rs          # VERSION + Source (impl SchemaSource)
│   ├── snapshots/      # Committed rendered DDL — the gate on current/
│   └── …               # one file per table
├── archive/            # Tests only: the install of every earlier version
│   ├── mod.rs          # at(version)
│   └── vN.sql          # version N's install, as it shipped
├── deltas/             # One rung per version bump, shipped
│   ├── mod.rs          # get(target_version)
│   ├── vN_to_vM.rs     # the rung's statements
│   └── snapshots/      # Committed rendered DDL — the gate on each rung
└── tests.rs            # Snapshot gates, migration guards, schema invariants
```

## Id columns

Every column holding an id (`id`, `*_id`) is declared with `sql::id_column`,
which renders `text COLLATE "C"` (`ID_COLLATION`). Ids are fixed-width,
zero-padded and ASCII, so byte order is their chronological order; the database
default collation would only add a locale comparison to every index probe and
sort over them.

A **logical** id column is the exception: it is declared with
`sql::logical_id_column`, which renders `bigint`. A logical id's at-rest form is
the `i64` whose digits are `<YYYYMMDD><COUNTER>`, so the number already orders
chronologically and needs no collation at all.

`test_id_columns_are_byte_collated` checks both rules on the column definitions,
and `test_every_table_has_a_primary_key` that every table has a key.
Note for deltas: PostgreSQL refuses to alter a column an RLS policy reads, so a
delta touching `project_id` drops and re-creates the table's policies around the
`ALTER`; and `text` and `bigint` cannot be the two sides of a foreign key, so a
delta changing an id column's type drops and re-adds the keys that span it.

Ids are minted by the application. A delta backfilling a new id column creates
`td_mint_id(instant)` (`sql::mint`), which mints the same `Id` as a
UUIDv7 stamped at `instant`, and drops it before it ends: the schema keeps no
functions. `td_mint_id_mints_application_ids_postgres` holds it to
`td_common::id`.

## Row-level security and the planner

Every project-scoped table carries `project_id`, and its RLS policy filters on
it. The planner estimates that filter like any other, so the schema keeps its
estimates from collapsing; when they collapse, it picks per-row nested loops
that scan a whole project per row:

- The policy is a bare equality on a sub-select,
  `project_id = (SELECT current_setting('app.project_id', true))`. A bare
  `current_setting` is folded to the project's id when planning, so a project
  the statistics have not seen yet (new, or grown since the last `ANALYZE`) is
  estimated at one row, and a cached plan keeps the estimate of the project it
  was planned for. Behind the sub-select the filter is estimated as the average
  project, and still serves as an index condition.
- Across tables: a reference between two project-scoped tables is a composite
  foreign key, `(project_id, x_id) REFERENCES parent (project_id, id)`, against
  the parent's `UNIQUE (project_id, id)`. The planner then reads both sides'
  tenant filters as one, instead of underestimating each join by the number of
  projects. It also keeps a row from referencing another project's.
  `test_project_scoped_references_carry_the_project` enforces it.
- Within a table: `current/` derives a `(dependencies)` statistic on
  `(column, project_id)` for each table's `id`, `collection_id` and references,
  so a filter on a key is not multiplied by the tenant filter it implies.
- Under RLS the planner uses a column's statistics, and pushes a condition into
  an index scan ahead of the policy, only for `LEAKPROOF` operators. Comparisons
  of integers, text, timestamps, booleans and uuids are; `LIKE`, `lower()` and
  the jsonb operators are not, so a prefix search on a large table is a range
  on a `COLLATE "C"` column rather than a `LIKE`.

None of this helps a table that has no statistics at all (never analyzed, or
analyzed while empty) until autovacuum analyzes it.

The td-queries load suite's `estimate_cases` check the result on multi-project
data under the tenant role, including a project created after the last
`ANALYZE`.

## Major versions and upgradeability

Tabsdata 2.0 is **not** in-place upgradeable from any earlier release. A 2.0
binary refuses to open any 1.x database and requires a fresh install.

The gate is the `tabsdata_version` row in `tabsdata_system`:

| `tabsdata_system.tabsdata_version` | Binary `CURRENT_TABSDATA_VERSION` | Outcome                                |
|------------------------------------|-----------------------------------|----------------------------------------|
| row missing                        | 2                                 | refused — treated as `1` (pre-2.0)     |
| 2                                  | 2                                 | proceed to `db_version` check          |
| anything else                      | 2                                 | refused with `IncompatibleMajorVersion`|

Pre-2.0 databases do not write `tabsdata_version`, so the absence of the row is
the unambiguous signal that the database belongs to a previous major.

`current::VERSION` (the integer in `db_version`) is the schema counter **within**
the current major and resets to `1` at each major bump. It cannot collide with
1.x on-disk values because the major gate fires first.

When 3.0 ships, the team decides whether to support 2.x → 3.x upgrade or repeat
this pattern (bump `CURRENT_TABSDATA_VERSION`, reset `db_version` to 1, refuse
2.x databases).

## Traits

A schema exposes its content as **structured parts** through `SchemaSource`;
deltas implement `SchemaDelta`:

```rust
pub trait SchemaSource: Send + Sync + 'static {
    fn current_version(&self) -> usize;
    fn tables(&self) -> Vec<String>;                       // required
    fn triggers(&self) -> Vec<String> { .. }               // default: none
    fn views(&self) -> Vec<String> { .. }                  // default: none
    fn indexes(&self) -> Vec<String> { .. }                // default: none
    fn statistics(&self) -> Vec<String> { .. }             // default: none
    fn seeds(&self) -> Vec<String> { .. }                  // default: none
    fn rls(&self) -> Vec<String> { .. }                    // default: none
    fn delta(&self, target: usize) -> Vec<String> { .. }   // default: no-op
}

pub trait SchemaDelta {
    const FROM_VERSION: usize;
    const TO_VERSION: usize;
    fn up() -> Vec<String>;
}
```

- `current/mod.rs` implements `SchemaSource` with its own `Source`
  (re-exported as `CurrentSource`), whose `delta` dispatches to `deltas/`. It is
  gated by the committed DDL snapshot under `current/snapshots/`
  (`test_schema_ddl_snapshot`): a schema edit surfaces as a reviewable SQL diff.
- Each `deltas::vN_to_vM::Migration` implements `SchemaDelta`, gated by its
  committed snapshot under `deltas/snapshots/vN_to_vM/`
  (`test_delta_ddl_snapshots`). A rung has shipped once released, so it never
  imports from `current/`: it declares its own `Iden`s and carries anything it
  needs from the version it starts at as constants.
- `archive/vN.sql` is version N's install as it shipped. The archive module is
  built for tests only (`test-utils`), so nothing of an earlier version reaches
  a release binary.

The snapshot guard (`crate::snapshot`, behind `test-utils`) is generic over any
`Fn() -> Vec<String>`, so other crates gate their own schemas with it, and
`snapshot::Frozen` is the frozen install their archives hand to the upgrade
tests — `te-schema` does both.

## How it works

| Path | Purpose |
|------|---------|
| `install_script(source)` | The **full install** from a source's parts: tables, triggers, views, indexes, statistics, seeds, RLS. Triggers precede seeds (so SCD2 `valid_to` maintenance covers seeded rows); RLS runs last (so `FORCE RLS` never rejects the seed inserts). |
| `derived_script(source)` | The derived objects a source creates after a delta ladder: indexes, statistics, triggers, then views. |
| `deltas::get(target)` | The statements upgrading from `target - 1` to `target`. Panics if no delta exists. |
| `archive::at(version)` | Tests only: the install of an earlier version, as a database installed at it holds it. |

**Fresh installs** run `install_script(&CurrentSource)` (also exposed as
`current::build`, which the DDL snapshot gates).

**Existing databases** within the same major run the delta ladder:
`UpgradeTransaction::upgrade_db_version` drops every derived object standing in
the schema, runs `deltas::get(target)` for each version from `db_version + 1`
to `CURRENT_VERSION`, then creates the target's derived objects. Each delta
bumps `db_version` itself as its last statement, so a delta reads as a complete
step on its own.

The whole upgrade — the drop, every delta, the rebuild, the version and edition
rows, and the RLS-role grants — runs as **one transaction**. A ladder that
fails part-way rolls all of it back, and the next run replays from the version
it started at; it never leaves a database at an intermediate version, nor
without its views and triggers. Deltas must therefore emit only
transaction-safe SQL: no `CREATE INDEX CONCURRENTLY`, no `VACUUM`.

## Changing the schema within a major

Follow these steps **every time** you modify tables, views, indexes, statistics
or seed data in `current/`.

### 1. Archive the current version

Before editing `current/`, copy its committed snapshot, which is exactly what
a database installed at the current version holds:

```bash
cp src/schema/current/snapshots/postgres.sql src/schema/archive/v24.sql
```

and append it to `ARCHIVES` in `archive/mod.rs`. Its length is tied to
`current::VERSION`, so the bump does not compile until the archive exists:

```rust
    include_str!("v24.sql"),
```

An archive is never edited afterwards.

### 2. Create the delta

Create `deltas/v24_to_v25.rs`. It declares its own `Iden`s rather than
importing them from `current/`, and carries as constants anything it needs
from v24 — a later edit to `current/` must never rewrite shipped migration SQL:

```rust
use sea_query::{ColumnDef, Iden, Table};

use crate::schema::render::{render_schema, update_db_version};
use crate::schema::version::SchemaDelta;

/// Frozen at v25: never re-point this at `current/`.
#[derive(Iden)]
enum Users {
    Table,
    Nickname,
}

pub struct Migration;

impl SchemaDelta for Migration {
    const FROM_VERSION: usize = 24;
    const TO_VERSION: usize = 25;

    fn up() -> Vec<String> {
        vec![
            render_schema(Table::alter().table(Users::Table).add_column(ColumnDef::new(Users::Nickname).text().null()).to_owned()),
            // Always bump db_version as the last statement.
            update_db_version(Self::TO_VERSION),
        ]
    }
}
```

Wire it up in `deltas/mod.rs` with `pub(crate) mod v24_to_v25;` and a match arm
in `get`: `25 => v24_to_v25::Migration::up(),`.

#### Views, triggers, indexes and statistics are rebuilt for you

A delta describes the **table** and data change only. Before the ladder runs,
the pool reads every view, trigger, trigger function, index and extended
statistic standing in the schema from PostgreSQL's catalog and drops it; an
index a constraint stands on (a primary key, a unique constraint) belongs to
its table and stays. After the ladder, it creates the target's. So a delta
never re-states, nor drops, a derived object: whatever an earlier version
declared and the target no longer does simply is not rebuilt.

The pre-ladder drop is also what lets a destructive delta (`DROP COLUMN`,
`ALTER COLUMN ... TYPE`) succeed: PostgreSQL records per-column dependencies on
the `SELECT *` a view expanded at `CREATE VIEW`, and freezes that column list,
so without the rebuild a delta that adds a column would leave the
`*__with_names` views serving the **old** columns. Trigger logic lives in each
trigger's function, which `pg_get_triggerdef` does not show, so
`migrated_schema_matches_fresh_install` fingerprints `pg_get_functiondef` too.

### 3. Make your schema changes in `current/`

Edit whichever files need to change.

### 4. Bump the version

In `current/mod.rs`: `pub const VERSION: usize = 25;`.

### 5. Refresh the DDL snapshots

```bash
TD_SNAPSHOT_UPDATE=1 cargo test -p td-schema --lib ddl_snapshot
```

The changes show up as reviewable SQL diffs under `current/snapshots/` and
`deltas/snapshots/v24_to_v25/`. Only the newest delta's snapshot is refreshed:
an older delta has shipped, so a change to its SQL — usually through a shared
helper it imports — fails instead, and is reverted.

### 6. Verify

```bash
cargo test -p td-schema
cargo test -p td-database
```

The key tests are:

| Test | Crate | What it checks |
|------|-------|---------------|
| `test_schema_ddl_snapshot` | td-schema | `current/` SQL matches the committed `current/snapshots/`. |
| `test_delta_ddl_snapshots` | td-schema | Each delta's SQL matches its committed `deltas/snapshots/vN_to_vM/`; `TD_SNAPSHOT_UPDATE` refreshes only the newest. |
| `test_archives_hold_an_install` | td-schema | Every version below the current one has its archive. |
| `test_migration_guard_deltas_exist` | td-schema | A delta exists for every version in `2..=current::VERSION`. |
| `test_migration_guard_deltas_bump_db_version` | td-schema | Every delta ends with the `db_version` bump. |
| `migrated_schema_matches_fresh_install_postgres` | td-database | **The migration invariant**: `archive(N) + deltas ≡ current` for every N, applied to a real database and compared object by object — columns, defaults, constraints, view bodies, trigger *and function* bodies, indexes and RLS policies. |

The td-schema tests only prove the pieces exist and render the committed SQL —
the equivalence itself is proven only by `migrated_schema_matches_fresh_install`,
so treat that one as the gate.

## Why intra-major deltas were reset for 2.0

Pre-2.0 carried a chain of deltas (v5→v6 … v9→v10 → v10→v11) and matching
frozen archives. In-place renames during the 2.0 cut (floating → logical /
physical, function variant → function patch) propagated into the archived SQL
and broke the archive/delta equivalence the migration-invariant tests asserted.
Rather than reconstruct snapshots for a path that nobody will travel — 2.0 is
a fresh install — the archives and deltas were emptied. The machinery (the
trait, the dispatch functions, the guard tests, the upgrade loop in
`UpgradeTx::upgrade_db_version`) stays in place, ready to be filled by the first
2.x in-major bump.

## Edition handling (`edition` row)

Unrelated to `db_version` and `tabsdata_version`. The `edition` row in
`tabsdata_system` tracks the Tabsdata edition (community / enterprise / etc.)
and has its own check/upgrade path in `td_database::pool`. See that module for
details.

## Instance identity (`instance_id` row)

The `instance_id` row in `tabsdata_system` holds a random UUID minted by
PostgreSQL (`gen_random_uuid()`) when the database is created, or by the v19 →
v20 delta for databases created before it. It never changes for the life of
the database. The apiserver reads it once at startup and serves it on
`GET /instance`; clients key per-instance state on it.
