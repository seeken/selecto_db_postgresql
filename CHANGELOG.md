# CHANGES

Unreleased
----------

- Fixed: nested writes below a stored row work where the row's filter has a `uuid`, such as
  the tenant. They were refused with `:invalid_value`.
- The details of `:required_data_rule_pending` name the field that the database's column
  cannot give the rule (`:fields`).
- Failed live and precommit reports keep up to 16 failed test names, each up to 160 characters.
- Security: an upsert that writes the tenant column, or has it in its conflict target, changes the
  row that it finds only if that row has the same tenant already, compared byte by byte.
  Otherwise it is a `:cardinality_mismatch`. The adapter
  reports this as `stored_tenants`. Needs the matching `selecto`.
- Fixed: a tenant column of type `uuid` takes a uuid in capitals. It was refused as
  `invalid_uuid`.
- Security: for a host with several tenants, or without a limit, an insert, update or upsert
  checks that a referenced row has the tenant of the row that refers to it. Needs the matching
  `selecto`.
- Fixed: the `timeout:` of a write also limits the statements that first ask for the columns
  of its table and for the version of the server. Before, each could wait 15 seconds for a
  server that does not answer. Needs the matching `selecto`.
- Fixed: `introspect_table/3` gives one association for a foreign key of several columns, by
  the column that is not the tenant's, and pairs a second column as `source_scope_key` and
  `target_scope_key`. `unpaired_keys` lists any further columns. Before, each
  column was paired with every other one, so an association could join by the wrong column.
  `has_many` and many-to-many associations use the column that the foreign key references,
  not the first one of the primary key.

- `introspect_table/3` with `expand: true` also finds a many-to-many association whose join
  table has a tenant column, alone, with a foreign key of its own or as part of the other
  two. `:tenant_field` names the column, `tenant_id` by default. Before, that association
  was missing from a generated domain.
- Security: tenants are compared exactly. In a `citext` tenant column, or one with a
  nondeterministic collation, tenants `a` and `A` could read, change and delete each other's
  rows. Store and bind one spelling of a tenant id. The SQL of a text tenant is longer; declare
  an integer or uuid tenant by its type, and it stays as it was. Needs the matching `selecto`.

- Breaking: an update that only the guard of a reference keeps from its rows is a
  `:cardinality_mismatch`, whatever count was expected. Before, it was a success with no rows
  if none was expected. Needs the matching `selecto`.

- An action that a person has to confirm (`docs/confirmation.md` in `selecto`) is compared,
  row by row, with what they were shown, and its preview reads the rows without a lock, so
  it also works on a read-only connection. Needs the matching `selecto`.

- Security, breaking: a write whose key another table shares, such as a user and its
  profile, is refused in a host's `REPEATABLE READ` transaction, with the code
  `:query_rule_not_evaluable`. Before, that transaction did not see the row that another
  tenant had just written, and both were stored.

- Security: a write of a parent and its children keeps to `max_items` and to rules that
  count the children when another write of the same parent runs at the same time. An
  upsert locks its row, or its table (`SHARE ROW EXCLUSIVE`) when the row is not there
  yet, in a `READ COMMITTED` transaction. Before, it ran at `SERIALIZABLE`, which
  protects only against other `SERIALIZABLE` transactions, so an upsert and an addition
  to the same parent could both be stored. Such an upsert needs the `UPDATE` privilege on
  the table, and other writes of that table wait until it is done.

- Breaking: a write that reads its parent's children to check them is refused in a host's
  `REPEATABLE READ` transaction, with the code `:required_data_rule_pending`. Use
  `READ COMMITTED` or `SERIALIZABLE`.

- Security: Postgrex is locked at 0.23.1, which refuses a decimal with a huge exponent
  instead of spending the CPU on it (CVE-2026-139965). The 0.23 series is supported from
  that version on, and 0.22 from 0.22.4 on, before which Postgrex has SQL injections of
  its own. The lock also has Ecto 3.15.0 (CVE-2026-118391).

- Breaking: a write whose `COMMIT` got no answer fails with `:transaction_outcome_unknown`,
  and its connection is closed. Before, it was `:query_enforcement` with the code
  `:query_rule_not_evaluable`, as if the write had been refused, or `:transaction_failed`
  on an Ecto repository and with a `:committed_effect_sink`. That goes for a lost
  connection, a time limit without an answer, a FATAL error and the SQLSTATEs 08xxx,
  40003, 53100, 58030, 57P01 to 57P05, 25P03 and 25P04.

- Breaking: a `COMMIT` that the server refuses has the same answer on an Ecto repository
  and with a `:committed_effect_sink` as on a pool: `:native_constraint_violation` with
  the category for a deferred constraint, else `:transaction_failed` with the `sqlstate`,
  such as 40001 or 40P01. Before, only the name of the driver's exception was left.

- Security, breaking: a child written through its parent has to meet the `where` and the `conditions` of that association, as it is stored and as the write leaves it. Otherwise the write is refused with `:cardinality_mismatch`. Before, a closed line could be stored, changed or deleted through an association of the open ones, and an owned set deleted the closed lines that it did not list. Needs the matching `selecto`.

- Fixed: on PostgreSQL 17 and later, several new children of an owned set take the keys that the database makes in the order in which they were given. Before, the planner's join decided, so with a large table 20 new children could get their keys in reverse. They are now written by a `MERGE` of their own, after the changed and the missing ones.

- Breaking: `mix selecto_db_postgresql.verify_sql`, and the tests with `--include postgres`, use the server that the environment names: `SELECTO_POSTGRES_TEST_URL`, or a host and a port. Without one they stop. Before, they used `localhost:5432`. Some of these tests also ran, and connected, without `--include postgres`.

- An owned set of children whose `identity_fields` are atoms, such as `[:id]`, is written with one `MERGE` on PostgreSQL 17 and later, as with `["id"]`. Before, each row had a statement of its own.

- Security: the statement that updates or deletes a child of a repository's cone contains the association, where that says more than which keys match. Before, a child that another session had taken out of it since the load was still changed. The child is locked first, so the condition sees what the other session did. Needs the matching `selecto`.

- Fixed: an update that changes which table a key refers to, such as the type of a note's parent, locks its rows before it writes them. Before, an update that waited for another session's change of the note was checked against the parent as it was before the wait, so a parent that the other session had changed or deleted was accepted. Such an update sends one statement more.

- An owned set of children whose parent depends on a type stays one `MERGE` on PostgreSQL 17 and later, which checks each row in its `RETURNING`. One row that fails refuses the whole write.

- Fixed: an update of several rows whose parents are in the same table is checked against the rows as it leaves them, not as they were. Needs the matching `selecto`.

- Security, breaking: a write is refused with `:cardinality_mismatch` when the row that it leaves meets the conditions of none of the associations that take its key to different tables, such as a note of type `"vendor"` below a customer. Before, it was stored. Needs the matching `selecto`.

- Fixed: `mix selecto.bench` runs. Before, it stopped at an Ecto function that does not exist, a missing adapter and a wrong call of Benchee. It takes `--warmup` as well.

- Text that PostgreSQL cannot store, because it is not valid UTF-8 or has a NUL, is refused with `:invalid_value`. Before, the write failed with `:execution_failed`.

- Data rules work on a table with a float, JSON, enum or array column that no rule reads. Before, every update, and every insert that gave such a column a value, was refused with `:required_data_rule_pending`. A rule that reads such a column is still refused.

- Security, breaking: a primary key that the database makes is checked, in the same transaction, against the tables that share it. Before, a new profile could get the `id` of another tenant's user. It is refused with `:cardinality_mismatch`. A write of a shared primary key also takes an advisory lock on it, so that concurrent writes of the two rows see each other.

- A value that its column cannot hold, such as `12` for a text column or `"x"` for an integer array, is refused with `:invalid_value`. Before, the write failed with `:execution_failed`. The statement was not run in either case.

- Security: `SelectoDBPostgreSQL.PG18.compile_write_with_diff/3` refuses, with `:ungoverned_write`, a command that carries the checks of a governed write, such as `:post_image`, `:query_enforcement` or `:tenant_fields`, and an `:authorization` option. Before, it returned a statement without them. Its documentation says that it returns a statement and is no governed write.

- Security: the stored row of a nested child is read and locked under the parent that the write names. Before, it was read by its own key, so a data rule could judge the child of another tenant's row, and the error told what it stored. Now it is that of a missing child, `:cardinality_mismatch`.

- Security: a foreign key guard with `presence: :optional` refuses a key that names another tenant's row and takes one that names none, for rows that share the key of the row they refer to. Before, such a guard was unknown.

- A decimal given as text, such as `"12.3400"`, is stored as that number, and text that is no decimal is refused with `:invalid_value`. Before, both failed with `:execution_failed`.

- Data rules work on a table with a `:time` column. Before, every update was refused with `:required_data_rule_pending`.

- Breaking: a `DateTime` in another zone, assigned to a column declared `storage: :naive_utc`, is stored in UTC, and so are host-bound `created_at` and `modified_at` columns of that kind in a session outside UTC. Before, the local time was stored. Find such rows by writer and date, and repair them once with `UPDATE t SET col = (col AT TIME ZONE '<zone>') AT TIME ZONE 'UTC' WHERE ...`. See `docs/read_clocks.md` of selecto.

- Writes accept times without an offset, read in the session's zone or as stored UTC, and dates and times for epoch columns. Both were refused.
- Security: the tenant guard of a reference takes a list of tenants, so that a write under a limit such as `{"tenant_id", {:in, [7, 8]}}` cannot refer to another tenant's row. Needs the `selecto` release that sends the list.

- A `date` column can be filtered with text, as in `{"day", "2026-01-12"}`. Before, the read failed with a database error.

- The names `lsn`, `repack` and `wait`, keywords since PostgreSQL 19, are quoted.

- The lock file takes `decimal` 3.2.1, which fixes [EEF-CVE-2026-137152](https://osv.dev/vulnerability/EEF-CVE-2026-137152): a long text could stall the parser. A host's own lock file decides for the host, so update `decimal` there too.
- Breaking: updates and deletes compare dates and times as reads do, so they choose the rows that a read of the same filter shows: values without an offset in the zone of the enforced query, else the host's or the session's, and epoch columns with fractions of a second. See the changelog of selecto, and review deletes.
- Renders the text of an instant in a named zone, and text without a zone as an instant in one, for the computed values of selecto.

- `date_trunc` for `Selecto.Expr.date_trunc/3`: a date, timestamp or instant, truncated to a timestamp of the same kind, in a named zone when one is given.

- JSON path existence is written `col #> ARRAY['a', 'b'] IS NOT NULL` instead of with the `?` operator, which some drivers read as a placeholder. It also follows array indexes. For a row without a document it is now false, not NULL, so its negation includes that row.

- A JSON path may start with an index, as in `$[0].name`, or be one, as in `$.0`. Both found nothing in an array, without an error. A number also names an array element in `json_exists`.

- A wildcard in a JSON path, as in `$.k[*]`, raises `invalid JSON path segment`, as on MySQL, MariaDB and SQLite. Before, it found nothing, without an error. So does a negative index in a path existence filter; JSON extraction still counts from the end of an array with it.

- `introspect_table/3` also returns `primary_key_constraint`, `unique_constraints`, `check_constraints`, `foreign_keys` (one entry per column, with `constraint_name`, `on_delete` and `on_update`) and `indexes`. Each column gains `physical_type`, `identity`, `generated` and `generated_expression`. The earlier members are unchanged.

- The primary key of a table or schema whose name needs quoting is now found.

V 0.6.0 - 2026-12-14
----------

- `supports?(:stream_batches)`: for `Selecto.stream_batches/2` a stream hands over each `Postgrex.stream/4` portal fetch (`max_rows`, default 500) as one `{rows, columns}` batch instead of one element per row, on a pool (producer task) and in a caller's transaction alike; an empty fetch is no batch. Ordinary streams are unchanged.

- A delete or key update that a foreign key declared `ON DELETE RESTRICT` or `ON UPDATE RESTRICT` refuses is a foreign-key violation on PostgreSQL 18 too. PostgreSQL 18 reports it as SQLSTATE 23001 (restrict violation); 17 and older report it as 23503. A write refused with 23001 now returns `:native_constraint_violation` with `category: :foreign_key_violation`, exactly as one refused with 23503 does; before, it was an unclassified `:execution_failed` with `sqlstate: "23001"`, which selecto_api answered as `500 internal_failure`. `normalize_error/1` gives a 23001 the category `:foreign_key_violation` as well; its `code` and `sqlstate` stay the server's (`:restrict_violation`, `"23001"`). As with 23503 on a delete, `table` and `constraint` are the referencing table and its constraint, not the written table. Only the SQLSTATE is read, never the message. 23P01 (exclusion violation) and every other state of class 23 stay unclassified.

- A unique violation's write error names the violated key's columns. The details of `:native_constraint_violation` gain `columns`: the key's columns in key order for a unique violation (`["tenant_id", "sku"]`), `nil` for the other classes. They are read from the start of the server's DETAIL (`Key (tenant_id, sku)=(7, A) already exists.`), so a conflicting value cannot change them, and a quoted name is returned without its quotes. `columns` is `nil` when the key is over an expression, when the DETAIL is not in English, and when the server sends no DETAIL (row-level security that applies to the connected role, or a role that may not read every key column). `category`, `constraint`, `column`, `table` and the other members are unchanged. selecto_api uses `columns` to name the fields of a unique violation.

- The same details gain `schema` and `direct?`. `schema` is the server's schema of `table`, so a caller can tell a table from one of the same name in another schema. `direct?` is `true` when the server attached no CONTEXT, that is, when the write statement itself raised the error, and `false` when a function, a trigger or a remote command it called did; only the presence of the CONTEXT is read, never its text. A trigger can raise the same SQLSTATE with a DETAIL and relation of its own making; such an error has `direct?: false`. selecto_api names fields only for a `direct?` violation on the relation the domain writes.

- Generated reads and writes write a name bare when it is lower-case letters, digits and underscores, does not start with a digit, and is not a keyword of PostgreSQL, DuckDB or SQLite; every other name is quoted. A table named with a keyword such as `desc`, `window`, `analyse` or `current_user` now reads its rows; it failed, or read the function of that name. Rows, columns and refusals are unchanged. DDL, catalog lookups, settings and role statements still quote every name, and `quote_identifier/1` still always quotes. An adapter that wraps this one quotes every name unless it declares `bare_sql_names/0` itself (see `Selecto.DB.Adapter`).

- A read with no time zone set no longer asks the session for its zone and date when nothing in it uses them. A plain read is one round trip again, with no transaction. It may still take 30 seconds or its `timeout:`, whatever the driver's own limit. An adapter of your own that wraps this one keeps asking, unless it declares `read_clock_independence/0` itself (see `Selecto.DB.Adapter`).

- A read with no time zone set through an Ecto repository now gets the whole of a `timeout:` longer than the repository's. It was cut at the repository's `:timeout`, 15 seconds by default.

- Reads with an explicit time zone work over a bare `{:pool, pid}` connection. They failed with `unsupported_adapter` unless a default adapter was configured.

- Protect clock-owned reads with the idle read-only policy, preserve aborted host transactions, and roll back completed Repo clock streams.

- Checked-out `stream/4` supports admitted reads with or without a database context.
  It preserves read classification, UTF8 admission, local deadlines and transaction
  ownership; the read-clock producer can sample and consume on the same checkout.

Beta release. Requires Selecto 0.6 (`>= 0.6.0 and < 0.7.0`). See docs/migration-0.6.md.

### Breaking changes — upgrading from 0.4.x

- Requires PostgreSQL 14 or later; the PostgreSQL 13 CI lane is removed.
- Integrates core 0.6's tagged `configure/3` / `configure!/3` and the
  unified `%Selecto.Error{code, type, details}`. Lazy read failures raise
  `Selecto.Error`; unknown external codes stay strings.
- Breaking: the materialized-path hierarchy renderer is removed with the core
  hierarchy kind. The adjacency hierarchy keeps every target column, applies the
  association's `where` to anchor and step, and stays within one tenant.
- Breaking: Postgrex is constrained to the 0.22 series.
- A failed read inside a host transaction leaves it aborted; the host must
  roll back before continuing. Use a host savepoint when recovery is required.
- Undeclared relations resolve through the host's `search_path`; declare schemas
  explicitly for deterministic relation resolution and configure session paths.
- UUID columns declared `:string` no longer bind as text. Declare `:uuid` or
  `:binary_id` and pass valid UUID values for native parameter encoding.
- Generated reads without a requested deadline now run outside a `READ ONLY`
  transaction. Writes reached through host views or functions can commit; they
  previously refused with SQLSTATE 25006 (`read_only_read`). Hosts requiring
  read-only enforcement must set `config :selecto_db_postgresql, read_deadline: :always`.
- A server `statement_timeout` is set only for a caller-requested deadline.
  The default 30-second limit uses the driver timeout, which drops the connection.
  Hosts requiring a server deadline and a reusable connection must set
  `config :selecto_db_postgresql, read_deadline: :always`.

### Added and changed

- Foreign-key guards and candidate lookups use plain SQL equality. Sync graphs
  on both MERGE (PostgreSQL 17+) and the ordered fallback (14-16) compare identity
  parameters at their portable types, without numeric or temporal narrowing.
  Portable `:string`/`:text` identities additionally cast to the target's resolved
  catalog base type only for string (S) and enum (E) categories, preserving citext,
  enum, `char(n)` and text-domain equality. Other categories retain portable text
  and refuse incompatible comparisons. The truncating `name` type also keeps the
  text operand despite its S category. `uuid` (category U) is also cast, since
  text to uuid is lossless. Because identities never narrow, a `:float` identity
  on a `real` column matches only values exactly representable in both types.
  Missing-row cleanup compares the identities rows returned from the column and
  applies no portable cast to them. Casts apply no column typmods or domain
  constraints; `format_type(oid, -1)` avoids implying `char(1)` for `char(n)`.
  Execution reads catalog facts once per node needing string identity typing,
  including on DBConnection connections; non-string nodes need no catalog query.
  Connection-free graph previews retain portable types and omit those catalog
  casts, so their identity comparison SQL can differ from execution.
- MERGE updates only source rows marked as existing. An insert identity that
  matches a stored row is unapplied and causes a cardinality mismatch even in
  mixed update/insert sync nodes; the graph rolls back. PostgreSQL 14-16's
  ordered fallback keeps INSERT semantics: when the identity has a unique index,
  the collision reports the native unique constraint and rolls back the graph.
  Without a unique index, a colliding insert adds a duplicate identity. This
  fallback behavior predates the MERGE changes.

- Database context for row-level security: a bound role and settings applied
  transaction-locally, first-use role admission, tenant binding and verification
  of caller-owned state. Streams pin their context connection, successful read
  streams roll back, and the context also covers EXPLAIN, previews, foreign
  pools and direct runtime transactions. See docs/db_context.md.
- Native CUBE and GROUPING SETS (`supports?(:cube)`, `supports?(:grouping_sets)`).
- RIGHT and FULL joins.
- Bound read clocks, durations and calendar periods. Calendar bounds follow the
  database session's dates and keep elapsed durations correct across daylight
  saving changes.
- TIMESTAMPTZ instants format as their wall clock in the requested zone,
  independent of the session TimeZone.
- Public transactions (`Selecto.transaction`, `Selecto.rollback/2`) on managed
  pools and Ecto repositories. Adapter `rollback/2` aborts the active
  transaction with its opaque reason.
- Governed direct writes: catalog-backed creation-graph inference, native stored
  rule candidates and parameterized bounded mutation expressions, with native
  table and column evidence for graph constraint failures.
- Mutation candidates keep physical source types, typmods and collations, share
  ISO temporal and UUID encoding with ordinary writes, and support UUID null,
  field and coalesce mutations.
- Governed writes check write scope in `RETURNING` and run as three statements.
- Host UUID codecs are honoured using described parameter types.
- Opt-in raw `jsonb` decoding (`raw_jsonb`) on caller-selected pools; normal
  JSON decoding is unchanged.
- Trusted write contexts can opt into field-aware parameters for post-image text
  comparisons.
- Mixed-case lateral aliases are quoted so PostgreSQL does not fold them, and
  single-array UNNEST sources declare their value column aliases.
- Ecto stays optional: its functions resolve at runtime, so hosts without Ecto
  get no optional-module warnings. Ecto setup parameters stay out of query logs
  and telemetry.
- Tenant-prefix routing qualifies physical read and write relations, including mixed-case function sources. Missing, hidden or inconsistent prefixes fail before database work.
- Text-search rank binds search text instead of interpolating it.
- Includes the unpublished 0.4.6 through 0.5.0 work: governed write/action execution, write graphs, owned collection synchronization, typed parameter validation and the public adapter contract.
- Generated idle reads use named statements by default (`statement_cache: false` disables caching for incompatible poolers).
- Host sessions own search paths, schema privileges, triggers and result settings. Reads inside a host transaction leave failed transactions for the host to roll back. Declare UUID fields as UUIDs for typed comparisons.
- Adds `days_between`, calendar-month range buckets and indexed declared-schema resolution.

V 0.4.5
----------

- Start the `:postgrex` application before opening direct adapter connections
  so direct adapter connections work reliably in script and generator contexts
  that have not already started dependency applications.
- Bump package version to `0.4.5`.

V 0.4.4
----------

- Updated packaged `selecto` compatibility and README dependency guidance for
  the coordinated Selecto ecosystem point release.
- Bump package version to `0.4.4`.

V 0.4.3
----------

- Dropped the library dependency on `selecto_components`; PostgreSQL adapter
  ownership now stays focused on the Selecto database-adapter contract without
  pulling UI package test/runtime dependencies.
- Updated README dependency guidance for the coordinated point release.
- Bump package version to `0.4.3`.

V 0.4.2
----------

- Dropped the library dependency on `selecto_updato`; PostgreSQL write-adapter
  ownership now stays inside `selecto_updato`'s generic write path instead of a
  package-local `UpdatoAdapter` module.
- Added `list_relations/2` support so PostgreSQL adapter introspection can
  return tables, views, and materialized views for DB-backed generator flows.
- Added `refresh_materialized_view/3` support, including concurrent refresh SQL
  for materialized-view publication workflows.
- Bump package version to `0.4.2`.

V 0.4.1
--------

- Relaxed the `selecto` dependency to allow releases from `0.4.0` up to `0.5.x`.
- Bump package version to `0.4.1`.

V 0.4.0
--------

- Introduced the standalone PostgreSQL adapter package for the external
  Selecto adapter architecture.
- Added PostgreSQL-owned hooks for execution, pooling, streaming, diagnostics,
  server version detection, and repo fallback behavior.
- Dropped the standalone `selecto_db_adapter` dependency now that
  `Selecto.DB.Adapter` ships with `selecto`.
- Updated installation guidance to depend directly on `selecto` plus
  `selecto_db_postgresql`.
- Bump package version to `0.4.0`.
