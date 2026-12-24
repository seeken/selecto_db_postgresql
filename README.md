# SelectoDBPostgreSQL

Install the 0.6.0 beta with `{:selecto_db_postgresql, "~> 0.6.0"}`.

The 0.6.0 beta native API migration is documented in [the migration guide](docs/migration-0.6.md).

PostgreSQL adapter package for the Selecto ecosystem.

This package provides `SelectoDBPostgreSQL.Adapter`, an external adapter module
for using Selecto against PostgreSQL via `postgrex`.

## Installation

```elixir
def deps do
  [
    {:selecto, ">= 0.6.0 and < 0.7.0"},
    {:selecto_db_postgresql, ">= 0.6.0 and < 0.7.0"}
  ]
end
```

Postgrex 0.23 from 0.23.1 on is the supported driver series, and 0.22.4 is
accepted; the lockfile and PostgreSQL matrix use 0.23.1. PostgreSQL 14 is the minimum supported server version;
the live CI matrix covers PostgreSQL 14–18.

## Verification

Run the package tests and the deterministic bounded adapter-safety model with:

```sh
SELECTO_ECOSYSTEM_USE_LOCAL=1 mise exec -- mix precommit
SELECTO_ECOSYSTEM_USE_LOCAL=1 mise exec -- mix selecto_db_postgresql.verify
SELECTO_POSTGRES_TEST_URL=postgres://postgres:postgres@127.0.0.1:55432/postgres \
  SELECTO_ECOSYSTEM_USE_LOCAL=1 mise exec -- mix selecto_db_postgresql.verify_sql
```

The database-independent bounded reports and live relational differential report
are complementary to the PostgreSQL matrix; their exact state spaces and
guarantees are documented in
[`docs/formal_verification.md`](docs/formal_verification.md).

Standalone source verification retains the immutable Core Git reference in
`mix.exs` and `mix.lock`. Assemble Hex package metadata separately with:

```sh
SELECTO_ECOSYSTEM_USE_LOCAL=0 SELECTO_HEX_PACKAGE_BUILD=1 mix hex.build
```

This assembly-only mode records the documented Core Hex version requirement,
since Hex packages cannot depend on Git sources. It does not change the source
verification pin or publish either package to a registry.

## Usage

Pass the adapter explicitly when configuring Selecto:

```elixir
selecto =
  Selecto.configure!(domain, pg_opts,
    adapter: SelectoDBPostgreSQL.Adapter
  )
```

## Prepared statements (on by default)

The adapter prepares each statement once per Postgrex connection under a
name, so later executions take one round trip (Bind/Execute) instead of two
(Parse/Describe, then Bind/Execute), as Ecto's default `prepare: :named`
does. A name is a hash slot of the SQL (256 slots by default), so each
connection holds at most that many prepared statements however many query
shapes are built. Set another slot count, or turn it off so every statement
is prepared unnamed:

```elixir
config :selecto_db_postgresql, statement_cache: 1024
config :selecto_db_postgresql, statement_cache: false   # or 0
```

**Behind a transaction-mode connection pooler** (PgBouncer before 1.21, or
1.21+ without `max_prepared_statements`) named statements do not work, since
they need a server session per connection: set `statement_cache: false`.

A statement the server no longer has (SQLSTATE 26000, after `DISCARD ALL` or
`DEALLOCATE`) or whose result type changed under it (0A000 "cached plan must
not change result type", after DDL) is prepared again and run once more.
Inside a transaction that error has already aborted the transaction, so it is
returned as the server gave it, as with any named statement (Ecto's
included). A statement whose slot name the session already holds from
elsewhere (42P05) runs unnamed.

Transaction controls and a read's opening use the simple protocol, one round
trip each. Governed-write parameters that are described per call,
introspection and function verification stay unnamed. On an Ecto repository
the repository's own `:prepare` setting governs the repository's queries, and
the adapter's own statements run unnamed there.

Server code swapping a named statement is outside the host/database-owner
threat model.

### Optional raw jsonb results

`Adapter.connect(raw_jsonb: true, ...)` creates a Postgrex connection/pool with
`types: SelectoDBPostgreSQL.RawJSONBTypes`. The default is `false`: jsonb objects still
arrive as maps. With the option enabled, non-NULL jsonb values (including array
elements) arrive as `Jason.Fragment`, preserving PostgreSQL's JSON text for
Jason output without decoding into Elixir values. Ordinary `json` is unchanged;
jsonb parameters are still encoded with Jason and SQL NULL is still `nil`.

This is a connection creation option, not an execution option. On a host-owned
Postgrex pool or Ecto repository, configure `types:
SelectoDBPostgreSQL.RawJSONBTypes` before starting it. A host with custom types
must prepend `SelectoDBPostgreSQL.Extensions.RawJSONB` to its own types module;
the adapter refuses `raw_jsonb: true` combined with a different `:types` module
instead of silently replacing the host's codecs.

Enable this only for callers prepared to handle fragments. Code that inspects
JSON values must decode them (for example, `Jason.decode!(Jason.encode!(value))`).
`selecto_api`'s canonical host does not accept fragments: it must decode them
before scalar validation and collection traversal, then use its canonical
encoder. PostgreSQL JSON text is not canonical response JSON; passing it
through would change canonical key order, whitespace and number validation.

## Connected database-function verification

The adapter advertises Selecto's `:function_verification` capability. Given a
normalized registered-function signature, `Selecto.verify_function/4` can ask
the connected PostgreSQL database to verify that exact signature before the
application relies on it:

```elixir
{:ok, report} =
  Selecto.verify_function(
    selecto,
    "similarity",
    ["product_name", {:param, "mountain"}],
    call_site: :select,
    mode: :strict
  )

report.status
#=> :database_resolved
```

The PostgreSQL verifier performs two complementary, non-executing checks:

1. It resolves the explicit PostgreSQL identity with `to_regprocedure` and
   reads `pg_proc`/`pg_namespace` metadata for the return shape, set-returning
   flag, volatility, current-database execute privilege, server version, and
   required extensions.
2. It submits a typed `SELECT` to Postgrex's parse/describe operation, then
   immediately closes the unnamed prepared statement. It does not bind values
   or execute the statement.

The verification request contains declared argument types, never runtime
argument values. Its evidence records `function_executed: false` and
`argument_values_transmitted: false`. A successful report proves only that the
exact declared signature resolves for the current connection context and that
the declared result shape and requirements match the current catalog. It does
not prove function semantics for any input.

Selecto types are mapped explicitly to PostgreSQL identities. Notable defaults
are `:string` to `text`, `:decimal` to `numeric`, `:float` to
`double precision`, `:naive_datetime` to `timestamp without time zone`, and
`:utc_datetime` to `timestamp with time zone`; arrays preserve the mapped
element type. `:unknown` and unsupported types produce `:indeterminate`
evidence without database dispatch.

The adapter distinguishes missing names, same-name signature mismatches,
return-shape mismatches, missing `EXECUTE` privilege, unmet extension/version/
volatility requirements, and indeterminate driver or connection failures.
Only `:database_resolved` satisfies Selecto's `mode: :strict` policy.

Connected resolution remains separate from semantic fixture evidence. The live
test suite first requires `:database_resolved`, then executes only package-owned
synthetic functions over null, empty, representative text, integer boundary,
predicate, and table-shape cases. Its volatile fixture asserts only result type,
finite row shape, and range invariants—never a deterministic value. Run these
controlled fixtures explicitly with:

```sh
SELECTO_ECOSYSTEM_USE_LOCAL=1 mise exec -- mix test \
  test/selecto_db_postgresql/function_semantics_integration_test.exs \
  --include postgres
```

Passing those fixtures is `:controlled_live_fixture` evidence for the enumerated
synthetic cases. It is not proof about arbitrary functions or inputs.

## Computed-value compatibility

The optional dialect callback `render_computed_value/2` renders the canonical
cast types and bound JSON text paths delegated by newer Core. It preserves
PostgreSQL cast targets, parameter ordering and SQL null behavior and rejects
unknown operations, targets and malformed fragment shapes.

Install the adapter implementation containing this callback before upgrading
Core to the adapter-owned computed-value compiler. Older Core pins continue to
compile with this adapter and keep their existing behavior. Older adapter commits
without the callback remain usable for ordinary queries, but newer Core refuses
computed casts and JSON text extraction through them. No additional adapter or
portable certification profile is claimed.

## Notes

- Placeholder style is `$N`.
- Identifier quoting uses double quotes.
- Pool-backed execution delegates to `Selecto.ConnectionPool`.
- The adapter declares `supports?(:execute_timeout)`: `Selecto.execute/2` runs
  the query in the calling process, and Postgrex gets the shorter of
  Selecto's remaining `:timeout` and the timeout that applied before
  (Postgrex's 15 seconds, or an Ecto repository's configured `:timeout`). A
  read with no time zone set gets Selecto's remaining time alone. Statements on a connection the caller already holds checked out run in a
  separate process abandoned at the timeout. See `execute/4`.

## Governed writes

Applications write through `SelectoUpdato`, which validates every command,
batch, and graph against the domain's `writes` contract and hands this adapter
a single-use `Selecto.Write.Authorization` for exactly that payload.
`execute_write/3` and `execute_prepared_write/3` refuse a write without one
with `:ungoverned_write` before any statement runs, and leave every row
unchanged. `execute_write_unsafe/3` and `execute_prepared_write_unsafe/3` skip
that check; they exist for trusted tooling and this package's own tests, never
for application code.

### Post-image check and its operational limits

Governed writes check the declared policy and payload-bound authorization,
keep tenant/scope predicates in WHERE, and check expected cardinality before
COMMIT. PostgreSQL and SQLite evaluate the post-image predicate in the same
statement's RETURNING, including storage coercion, defaults and BEFORE-trigger
effects where supported. A false or unknown result rolls back the atomic unit.
Host-installed triggers, rules, views, RLS policies and concurrent owner DDL
are the schema owner's responsibility. Governed writes do not inspect catalogs
or re-read rows solely to defend against those objects. Host transaction,
non-relaxing deadline and exact-value contracts remain in force.

Language bindings that require all text data to stay in parameters can set
`context: %{selecto_bind_post_image_text: true}` in their trusted write options.
The post-image predicate then uses the same field-aware parameter compiler as
the write predicate, including UUID and temporal encoding. The default host
route retains its existing untyped SQL-literal comparison semantics.
With this flag, text sent to a non-text column is refused rather than coerced.

## Reads

A Selecto read runs on one checked-out connection, and the server's
transaction status decides its shape (`DBConnection.status/1`, so a
transaction opened with a raw text `BEGIN` is the host's too):

- **No transaction open, a generated read:** the statement alone, in
  autocommit: no transaction, no `READ ONLY`, no `statement_timeout`, one
  round trip once it is prepared. **It is not read-only:** a generated read
  that reaches a view or function of the host's that writes (an audit
  function, `nextval`) commits that write. It was previously refused with SQLSTATE 25006; a host that
  wants that refusal back gives its read role or read pool
  `default_transaction_read_only = on`.
- **No transaction open, a read with a deadline, or hand-built text:** the
  read is a transaction of its own. One simple query begins it and sets what
  it needs (`BEGIN READ ONLY`, and the deadline as a `statement_timeout`),
  the query and `ROLLBACK` follow. Nothing it reaches can write and nothing
  it changes outlasts it: a view using `nextval` or an audit function refuses
  (`query_rule_not_evaluable`, `reason: :read_only_read`). For hand-built
  text that is what makes "hand-built writes refuse" hold. A generated read
  that locks rows (`FOR UPDATE`, `FOR SHARE`) is not read-only; its locks end
  with it. A `ROLLBACK` that fails closes the connection, so the holder's
  next statement says so. `config :selecto_db_postgresql, read_only_reads:
  false` turns `READ ONLY` off for generated reads here too.
- **Inside the host's transaction:** the read is the host's own statement.
  With a deadline, one statement sets the read's `statement_timeout` local
  to the transaction, the query runs as written, and the prior
  `statement_timeout` is put back; without one the query is all that is
  sent. Its locks, snapshot and any write a view makes belong to that
  transaction. A read that fails (a timeout, a missing relation) leaves the
  transaction aborted for the host to roll back; Selecto never sends `COMMIT`
  or `ROLLBACK` for a transaction it does not own, and kills no process on
  such a connection.
- **Encoding.** Every read refuses a session whose `client_encoding` is not
  UTF8 (`reason: :client_encoding`), before anything is sent. The value is
  the one the server reports to the driver (ParameterStatus,
  `Postgrex.parameters/2`, kept current through `SET`, `RESET`, `ROLLBACK`
  and reconnect), so the check costs no round trip. A connection that does
  not expose it is asked with one `SELECT`.
- **Timeouts.** A server deadline is sent only when one is asked for. A
  read's `timeout:` (on `Selecto.execute/2`) is the server's
  `statement_timeout`, local to the read's own transaction, so the session's
  value is unchanged afterwards; a shorter `statement_timeout` of the host's
  stands, and the connection's own limit comes a few seconds later, for a
  server that does not answer at all. A read **without** `timeout:` gets no
  `statement_timeout`: it runs under the driver's own timeout (Postgrex's 15
  seconds, the repository's `:timeout`, or the deadline of the checkout the
  host holds), and when that fires the driver drops the connection rather
  than cancelling the statement on a connection that stays. Selecto's 30
  second default still bounds the call. A read with no time zone set, outside a
  transaction or checkout of the host's, is not cut at the driver's timeout: it
  has Selecto's 30 seconds or its own `timeout:`. To send every read's deadline to the
  server, as releases between 2026-11-05 and 2026-11-20 did, at the cost of a
  transaction around every read (three round trips instead of one):

  ```elixir
  config :selecto_db_postgresql, read_deadline: :always   # default :explicit
  ```
- **Statements are Selecto's or the host's.** A statement is Selecto's only
  when its executor stamped it (`selecto_generated`, or `selecto_raw_sql` for
  one carrying a host fragment: a custom column's `select:`, a
  `raw_sql_filter`, a `{:ref, text}`, an `{:exists, sql}`). Anything else
  given to a read path is hand-built: the host's own code. **Never build
  hand-built text or a raw fragment from end-user input.** Hand-built text
  must be one statement beginning `SELECT`, `WITH`, `VALUES`, `TABLE`, `SHOW`
  or `EXPLAIN` (`reason: :hand_built_not_a_read`). With no transaction open
  it runs as written, under `READ ONLY`, and so does a generated statement
  carrying a host fragment. In the host's transaction nothing
  would stop a write, so text whose words could write (`INSERT`, `UPDATE`,
  `DELETE`, `MERGE`, `TRUNCATE` or `INTO`, as a data-modifying `WITH` or
  `SELECT INTO` uses, and `EXPLAIN ANALYZE` of one) refuses before anything
  is sent (`reason: :hand_built_in_host_transaction`); a row lock is
  allowed, and so are sequences and the host's own functions and views. The
  check reads words, not meaning (a column named `update` refuses too; a
  quoted `"delete"` or one in a string literal does not): it stops honest
  mistakes, not evasion.
- **Declared schemas.** Selecto compiles relation names plainly. A relation
  a domain declares with `source_schema` next to its `source_table` is
  written `"schema".relation` in the statement a read runs (and in its
  stream and EXPLAIN); a write names it with a `"schema.relation"` relation.
  A nested query (subquery join, CTE, LATERAL) whose domain declares no
  schema takes its enclosing query's declared root, as an ad-hoc join's
  table does, and a retargeted query its origin's. The statement names a
  relation once, so a name read in two schemas, or declared in one query of
  the statement and not in another, refuses (`reason: :relation_ambiguous`).
  Nothing is read from the catalog for this. A relation no domain declares
  a schema for resolves by the session's `search_path`.
- **Lists.** Within a Selecto statement a name read as a table is never also
  a CTE or VALUES list's name: a table named like a list defined in the
  statement refuses (`reason: :cte_name_collision`), as does one name
  defined twice with different lists (`reason: :cte_name_redefined`). A
  query's root reads a list of its name when its domain declares no
  `source_schema` and the query defines that list. A raw CTE
  (`{:raw_cte, sql, params}`) is the host's own text: plain
  `name [(columns)] AS [NOT] [MATERIALIZED] (...)` definitions whose `$n`
  placeholders its params bind exactly; anything else refuses
  (`raw_cte_unparsed`, `raw_cte_params_mismatch`).
- **Streams** follow the same rules in a transaction of their own: a
  connection in the host's transaction, or a session that is not UTF8, is
  refused at the call (`reason: :stream_in_transaction`,
  `:client_encoding`).
- **EXPLAIN is a read.** `Selecto.explain/2`, `explain_analyze/2` and
  `QueryAnalyzer` run exactly as the read itself would.
- **`Selecto.to_sql/2` and `gen_sql/2` are compile-only**, without declared
  schemas; run a read through `Selecto.execute/2`.
- **uuid columns** declared `:uuid` take their text value as a uuid; a write
  binds a uuid column's text (a domain over uuid included) whatever its
  field type, and text that is no uuid refuses (`reason: :invalid_uuid`), as
  does a non-canonical spelling on a tenant column.

## Writes

A governed write runs in a transaction the adapter opens (READ COMMITTED),
or under a savepoint of its own in the host's transaction, which a refused
write rolls back. On native Postgrex connections the opening is a single
`BEGIN ISOLATION LEVEL READ COMMITTED`. Before binding each command,
Postgrex's live ParameterStatus map must report UTF8 (otherwise
`reason: :client_encoding`). The fresh unnamed parameter description and Postgrex's loaded type metadata
identify UUID values, including domains and custom host UUID codecs, without
a facts query or an adapter schema cache. SET/RESET, rollback, DISCARD ALL and DDL are observed on the next
command. The custom module/Ecto execution path retains its facts query and
isolation setup because that API does not expose the checked-out Postgrex
handle here. A configured committed-effect sink also retains Postgrex's
transaction API and separate isolation SET, so the supplied public transaction
handle supports nested driver transactions. Generated write SQL names
its operators and functions plainly and its relation as the command names
it. The statement returns its scope decision in RETURNING; no separate
catalog or physical-identity recheck runs.

The private same-statement scope receipt is exactly `selecto_post_image_key_0`.
It is appended after the requested RETURNING fields and contains the written
row's positive `tableoid` only when the required scope holds, otherwise NULL.
The adapter checks every receipt and removes that last field by position before
returning public rows. This stable private name also permits the Elixir-specific
ASM001 observer to validate and normalize real driver receipts without a reread.

A write the database refuses with a unique, not-null, foreign-key or check
violation (SQLSTATE 23505, 23502, 23503, 23514) returns
`:native_constraint_violation`. So does SQLSTATE 23001 (restrict violation):
PostgreSQL 18 reports with it the delete or key update that a foreign key
declared `ON DELETE RESTRICT` or `ON UPDATE RESTRICT` refuses, which 17 and
older report as 23503. Its `category` is `:foreign_key_violation`, as for
23503. Any other SQLSTATE of class 23, including 23P01 (exclusion
violation), stays an unclassified write failure. The details carry:

- `category`, and the server's own error fields `constraint`, `schema`,
  `table` and `column`, as sent (`nil` when the server sent none). `schema`
  is the schema of `table`: a table of that name in another schema is
  another relation. A partitioned table reports the partition that holds the
  row. A temporary table reports its session's `pg_temp_N`. When a foreign
  key refuses a delete or a key update, `table` and `constraint` are the
  referencing table and its constraint, not the written table.
- `columns`: for a unique violation, the violated key's columns in key
  order; `nil` for the other classes. This is the one member read from
  message text. It is read from the start of the server's DETAIL
  (`Key (tenant_id, sku)=(7, A) already exists.`), one name at a time up to
  the `)=(` that ends the list, so a conflicting value, which the server
  prints unescaped after it, cannot change it, and only the names are kept.
  A name is bare (lower-case letters, digits and underscores) or
  double-quoted; a quoted name is returned without its quotes. `columns` is
  `nil` whenever the list is not plain names: a key over an expression, a
  DETAIL in another language (`lc_messages`), or no DETAIL at all. The
  server sends no DETAIL when row-level security applies to the connected
  role (it does send it to the table's owner, a superuser or a role that
  bypasses row-level security) or when the role may not read every key
  column.
- `direct?`: `true` when the server attached no CONTEXT to the error, which
  means the write statement itself raised it; `false` when it was raised
  inside a function, a trigger or a remote command the statement called.
  Only the presence of the CONTEXT is read, never its text. An error that is
  not the statement's own may be about any relation, and a trigger can raise
  the same SQLSTATE with a `DETAIL`, `SCHEMA`, `TABLE` and `COLUMN` of its
  own making (`RAISE ... USING ERRCODE = 'unique_violation', DETAIL = ...`),
  so a caller that names columns to an end user should require `direct?`,
  as selecto_api does.

Nothing else of the server's message reaches the details: not the primary
message, not the values in the DETAIL, not the CONTEXT text, not the
statement.

## What the host must provide

Selecto's statements run in the host's session, under its settings, and
resolve names as the host's own queries do. The host provides:

- **`client_encoding` UTF8.** Bound values are UTF-8; read as another
  encoding a tenant name with an accent is another tenant's. It is checked
  by every read, stream and write.
- **A `search_path` that names the application's schemas**, or
  `source_schema` on the domains. An extension (`citext`) must be in a
  schema on the path for its operators to apply.
- **No untrusted role with `CREATE` on a schema on the path.** An operator
  or function created there (an exact-type `=` over `varchar`, a
  `lower(varchar)`) would be chosen over `pg_catalog`'s, for Selecto's
  statements as for any other. Triggers, views and row-security policies
  must schema-qualify the functions they call, and must not change session
  state (`search_path`, temporary relations) that later statements rely on.
- **Transactions through a handle** (`Postgrex.transaction/3`,
  `DBConnection.run/3`, an Ecto repository). A raw text `BEGIN` is seen and
  respected, but a pool can reconnect between statements and the host's
  following statements would autocommit.

## Atomic write graphs and MERGE

The adapter executes `Selecto.Write.Graph` inside one native transaction. It
resolves generated parent keys, enforces every row cardinality, and rolls back
the complete graph on any ownership or statement failure.

`SelectoUpdato.DirectWrite.execute_graph/4` can infer creation-only composition
from validated, immediate, single-column foreign keys on non-null child
columns. PostgreSQL catalogs establish the physical edge and child cardinality;
relation locks protect that proof until dispatch, where the edges are checked
again. This inference grants inserts only, without granting update or cleanup.

Governed writes support bounded mutation trees for arithmetic, field references,
typed nulls and coalesce. Operands use numbered parameters, and simultaneous
assignments read the prior row. Native rule candidates reconstruct protected
sources with their physical types, typmods and collations, then evaluate and
assign expressions in one temporary projection rolled back to a savepoint.
ISO date and timestamp inputs use the ordinary write parameter conversion.
UUID candidates expose canonical text to rules; UUID null, field-reference and
coalesce expressions convert consistently between native storage and text.
Columns that no rule reads may have any type; a rule that reads a float, JSON,
enum or array column fails closed. Required rules depending on unknown defaults, identities or generated
values fail closed before business DML. These capabilities do not provide a
protected upsert-rule strategy.

Owned-set sync automatically selects the strongest safe strategy supported by
the connected server:

| Server | Strategy |
| --- | --- |
| PostgreSQL 17+ | One relation-level `MERGE` with `RETURNING`, `merge_action()`, and `WHEN NOT MATCHED BY SOURCE` delete-missing |
| PostgreSQL 15–16 | Ordered parameterized updates/inserts plus identity-safe delete-missing in the same transaction |
| Older/unknown | The same ordered atomic fallback; no MERGE claim is advertised |

Pure nested inserts continue to use `INSERT … RETURNING`; they are not forced
through `MERGE`. Updato does not expose a strategy switch. Capability reporting
includes `merge`, `merge_returning`, and `merge_delete_missing` so diagnostics
can explain the selected path.

## Stream cancellation

Early stream termination sends a cooperative cancellation message and waits
for the cursor worker to unwind before using a bounded forced shutdown. This
preserves the checked-out PostgreSQL session instead of unnecessarily killing
and reconnecting it. The connected stream regression checks the same backend
PID and a session-local temporary table after cancellation.

Run `mix test --include postgres` for connected adapter tests. Name the server with `SELECTO_POSTGRES_TEST_URL`, or with `SELECTO_POSTGRES_TEST_HOST` and `SELECTO_POSTGRES_TEST_PORT`; `SELECTO_POSTGRES_TEST_USER`, `_PASSWORD` and `_DATABASE` are optional, and libpq's `PG*` variables stand in for all of them. There is no default server: without a name the tests, and `mix selecto_db_postgresql.verify_sql`, refuse to start. The sibling
SPA API's `scripts/verify_postgres_exports.exs` additionally exercises exact
scalar exports, early cancellation, disk-backed worksheet rollover and the
canonical API engine helper against synthetic session-local data.

## Local Workspace Development

For local multi-repo workspace development, set:

```bash
SELECTO_ECOSYSTEM_USE_LOCAL=true
```

When enabled, this package resolves a local path for `selecto`.

For a non-local build, set `SELECTO_ECOSYSTEM_USE_LOCAL=0`. The current interim
profile resolves Selecto from an exact GitHub commit; public Hex publication is
deferred.

## Database row-policy context

`Adapter.connect/1` accepts trusted `allowed_roles`, `allowed_settings`,
`db_context: :optional | :required`, and `tenant_binding` options. With these
declarations it returns a `Selecto.Runtime.Context` for `Selecto.configure!/2`.
For an existing pool use `Selecto.DBContext.configure!(Adapter, pool, options)`.
Execute with `db_context: [role: "app_user", settings: %{"app.tenant_id" => "7"}]`.
Reads/streams roll back their context; governed writes commit or roll back it.
Caller-owned transactions are verified without changing role/settings.
See the [database context guide](docs/db_context.md) for declarations, ownership,
RLS grants, tenant binding, privacy and measured wire costs.

## License

Licensed under the [MIT License](LICENSE).

### Checked-out streams and read clocks

`stream/4` also accepts a checked-out Postgrex transaction handle without a database
context. The caller opens and consumes that cursor in the owning process; the
adapter joins the transaction and does not commit or roll it back. Read text
classification, UTF8 admission, context verification and local deadline restoration
still apply. `stream_scope/1` identifies these handles as `:caller`; pools can use a
`:producer` scope so Core samples the session clock and consumes the cursor in one
transaction. Core-owned streams retain the usual read-only policy for their cursor.

An owned clock-stream scope refuses a pool already in an unowned transaction and
rolls back on completion or halt. This preserves stream cleanup even when the
host disables read-only reads. Caller-owned transactions retain caller ownership.
