# CHANGES

V 0.6.0 - 2026-12-14
----------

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

- Foreign-key guards and candidate lookups use plain SQL equality. PostgreSQL
  17+ MERGE casts only portable `:string`/`:text` source identities in `ON` to
  the target column's catalog base type, preserving citext, enum, `char(n)` and
  text-domain equality without column typmods or domain constraints. Base names
  use `format_type(oid, -1)` so `char(n)` comparisons do not imply `char(1)`.
  Numeric and temporal identities keep their portable source types in `ON`
  rather than narrowing to the column type. Connection-free graph previews
  retain portable types and omit execution's catalog identity casts.
- MERGE updates only source rows marked as existing. An insert identity that
  matches a stored row is unapplied and causes a cardinality mismatch even in
  mixed update/insert sync nodes; the graph rolls back. PostgreSQL 14-16's
  ordered fallback keeps INSERT semantics and reports the native unique
  constraint for that collision, also rolling back the graph.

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
