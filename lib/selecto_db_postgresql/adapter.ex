defmodule SelectoDBPostgreSQL.Adapter do
  @moduledoc """
  PostgreSQL adapter for Selecto.

  Writes reach this adapter through the governed entry point, `SelectoUpdato`.
  `execute_write/3` and `execute_prepared_write/3` refuse a write without the
  `Selecto.Write.Authorization` issued for exactly that payload
  (`:ungoverned_write`). `execute_write_unsafe/3` and
  `execute_prepared_write_unsafe/3` skip that check and exist for trusted
  tooling and adapter tests only.

  Attached tenant prefixes qualify physical read relations as separately quoted
  schema and table identifiers; CTE/VALUES names remain local. The core refuses
  prefix-bearing portable writes, retargets and host SQL fragments, matching the
  Perl contract. Raw `execute/4` and `stream/4` reject any `prefix:` option: raw
  text has no Selecto relation context. Prefix routing never changes search_path.

  ## Write graph previews

  PostgreSQL 17+ sync graphs can execute as MERGE. On both MERGE and the ordered
  fallback, identity parameters use their portable types, so comparisons never
  narrow numeric or temporal identities to the column type. For identities
  declared `:string` or `:text`, execution additionally casts the source identity
  to the column's catalog base type only for category S (string) or E (enum).
  This preserves native equality for citext, enums, `char(n)` and text domains
  without applying column typmods or domain constraints. Other catalog categories
  retain the portable text operand and refuse incompatible comparisons. The
  truncating `name` type also keeps the text operand despite its S category.

  Ordinary DBConnection writes use ParameterDescription without catalog SQL.
  Sync nodes with string identities need the catalog category and base type to
  choose native string equality; execution reads them once per node on its
  checked-out connection and reuses them for fallback rows and cleanup. Sync
  nodes with only non-string identities need no such query.

  Connection-free graph previews know only portable field types and emit those
  source types without the catalog identity casts. Previews do not query the
  catalog; their identity comparison SQL can therefore differ from execution.

  ## Reads

  A read Selecto generated runs as one statement on an idle connection: no
  transaction, no `READ ONLY`, one round trip once its statement is prepared.
  Three kinds of read are a transaction of their own instead (one simple query
  that begins it and sets what it needs, the query, `ROLLBACK`):

  - a read with a deadline that was asked for (`timeout:` on `Selecto.execute/2`):
    `READ ONLY` unless it locks rows, with the deadline as a `statement_timeout`
    local to that transaction, so the session's value is unchanged afterwards;
  - hand-built text, always `READ ONLY`: that is what refuses a hand-built
    write (`read_only_read`, SQLSTATE 25006);
  - a stream, for its cursor.

  Inside the host's transaction (`DBConnection.status/1`, so a raw `BEGIN` is
  the host's) a read is the host's own statement; a deadline that was asked for
  is set before it and put back after it, and a read that fails leaves that
  transaction for the host to end. Hand-built text must be a read by its first
  word, and in the host's transaction refuses by its words when it could write
  (`hand_built_in_host_transaction`). Relations a domain declares a schema for
  are qualified using that declaration.

  A generated read is not `READ ONLY`, so one that reaches a view or function
  of the host's that writes commits that write. It was previously refused with SQLSTATE 25006.

  Every read refuses a session whose `client_encoding` is not UTF8
  (`reason: :client_encoding`). The value is the one the server reports to the
  driver (ParameterStatus, `Postgrex.parameters/2`), so the check costs no
  round trip; a connection that does not expose it is asked with one `SELECT`.

  ### Deadlines

  A server `statement_timeout` is sent only for a deadline that was asked for:
  `timeout:` on the call. A read without one runs under the driver's own
  timeout (Postgrex's 15 seconds, the repository's `:timeout`, or the deadline
  of the checkout the host holds), and Selecto's 30 second default bounds the
  call as before. A read with no time zone set, outside a transaction or
  checkout of the host's, is not cut at the driver's timeout: it has Selecto's
  30 seconds or its own `timeout:`. To send a server deadline with every read, as releases
  between 2026-11-05 and 2026-11-20 did, at the cost of a transaction around
  each read (three round trips, not one):

      config :selecto_db_postgresql, read_deadline: :always

  ## What the host must provide

  Selecto's statements run in the host's session and resolve names as the
  host's own queries do: `client_encoding` UTF8, a `search_path` naming the
  application's schemas (or `source_schema` on its domains), no untrusted role
  with `CREATE` on a schema on the path, and transactions through a handle.

  ## Prepared statements

  By default the adapter prepares each statement once per connection under a
  name, so later executions take one round trip (Bind/Execute), as Ecto's
  default `prepare: :named` does. The default keeps 256 names per connection;
  set another count, or turn it off:

      config :selecto_db_postgresql, statement_cache: 1024
      config :selecto_db_postgresql, statement_cache: false   # or 0

  Off, every statement is prepared unnamed, which costs two round trips
  (Parse/Describe, then Bind/Execute). Named statements need a server session
  per connection, so set `statement_cache: false` behind a transaction-mode
  pooler (PgBouncer before 1.21, or without `max_prepared_statements`).

  A name is a hash slot of the SQL, so each connection holds at most that many
  prepared statements however many query shapes are built; two shapes sharing
  a slot replace each other. A statement the server no longer has (SQLSTATE
  26000, after `DISCARD ALL` or `DEALLOCATE`) or whose result type changed
  under it (0A000, after DDL) is prepared again and run once more. Inside a
  transaction that error has already aborted the transaction, so it is
  returned as the server gave it, as with any named statement.

  Transaction controls, a read's opening, write parameters that are described
  per call, introspection and function verification stay unnamed. Ecto
  repository connections keep the repository's own `:prepare` setting for the
  repository's queries; the adapter's own statements run unnamed there.
  """

  defmodule Control do
    @moduledoc false
    # See control/1.
    @enforce_keys [:sql]
    defstruct [:sql]
  end

  defmodule ReadOpening do
    @moduledoc false
    # Only adapter-owned SQL and an integer deadline, never business text.
    @enforce_keys [:read_only?, :timeout]
    defstruct [:read_only?, :timeout]
  end

  @behaviour Selecto.DB.Adapter
  @behaviour Selecto.DB.WriteAdapter

  alias Selecto.SQL.QualifiedIdentifier
  alias Selecto.Write.Authorization
  alias Selecto.Write.Batch
  alias Selecto.Write.CandidateRequest
  alias Selecto.Write.CandidateState
  alias Selecto.Write.Capabilities
  alias Selecto.Write.Command
  alias Selecto.Write.CommittedEffectSink
  alias Selecto.Write.Error
  alias Selecto.Write.Graph
  alias Selecto.Write.Graph.Materializer
  alias Selecto.Write.RecordRequest
  alias Selecto.Write.RecordState
  alias Selecto.Write.ReferenceConditions
  alias Selecto.Write.ReferenceGuards
  alias Selecto.Write.Result
  alias SelectoDBPostgreSQL.DeclaredSchema
  alias SelectoDBPostgreSQL.FunctionVerification
  alias SelectoDBPostgreSQL.GraphCompiler
  alias SelectoDBPostgreSQL.HandBuilt
  alias SelectoDBPostgreSQL.Identifier
  alias SelectoDBPostgreSQL.PostImage
  alias SelectoDBPostgreSQL.TableCatalog
  alias SelectoDBPostgreSQL.WriteCompiler
  alias SelectoDBPostgreSQL.WriteParameter

  @read_committed "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"

  @native_type_mappings %{
    "int2" => :integer,
    "int4" => :integer,
    "int8" => :integer,
    "float4" => :float,
    "float8" => :float,
    "numeric" => :decimal,
    "decimal" => :decimal,
    "money" => :decimal,
    "bpchar" => :string,
    "name" => :string,
    "citext" => :string,
    "bool" => :boolean,
    "timestamptz" => :utc_datetime,
    "jsonb" => :map,
    "_int4" => {:array, :integer},
    "_text" => {:array, :string},
    "_varchar" => {:array, :string},
    "_numeric" => {:array, :decimal},
    "inet" => :string,
    "cidr" => :string,
    "macaddr" => :string,
    "point" => :string,
    "line" => :string,
    "lseg" => :string,
    "box" => :string,
    "path" => :string,
    "polygon" => :string,
    "circle" => :string,
    "public.geometry" => :geometry,
    "public.geography" => :geography,
    "bytea" => :binary,
    "tsvector" => :text_search_document
  }

  @impl true
  def name, do: :postgresql

  @impl true
  def dialect, do: SelectoDBPostgreSQL.Dialect

  @impl true
  def identifier_policy, do: %{max_bytes: 63}

  @impl true
  def capability(:text_search) do
    %{
      feature: :text_search,
      supported?: true,
      modes: [:websearch, :plain, :phrase, :boolean, :natural, :prefix],
      governed_lookup?: true,
      default_mode: :websearch,
      document_type: :text_search_document,
      help: "Full-text search with web-style, plain, phrase, or boolean query modes."
    }
  end

  def capability(feature) do
    %{feature: feature, supported?: supports?(feature)}
  end

  @impl true
  def analyze_query(selecto, options),
    do: SelectoDBPostgreSQL.QueryAnalyzer.analyze_query(selecto, options)

  @impl true
  def analyze_index_usage(selecto, options),
    do: SelectoDBPostgreSQL.QueryAnalyzer.analyze_index_usage(selecto, options)

  @impl true
  def table_statistics(selecto, _options),
    do: SelectoDBPostgreSQL.QueryAnalyzer.get_table_statistics(selecto)

  @impl true
  def normalize_type(type) when is_binary(type) do
    normalized = type |> String.trim() |> String.downcase()
    Map.get(@native_type_mappings, normalized, type)
  end

  def normalize_type(:jsonb), do: :map
  def normalize_type(:tsvector), do: :text_search_document
  def normalize_type(:citext), do: :string
  def normalize_type(type), do: Selecto.TypeSystem.normalize_type(type)

  @impl true
  def type_family(type), do: type |> normalize_type() |> Selecto.TypeFamily.of()

  @impl true
  def normalize_execution_result(%{rows: rows, columns: columns, num_rows: num_rows} = result)
      when not is_struct(result) and map_size(result) == 3 and is_list(rows) and
             is_list(columns) and is_integer(num_rows) and num_rows >= 0 do
    if all_binaries?(columns),
      do: {:ok, result},
      else: {:ok, %{rows: rows, columns: normalize_columns(columns), num_rows: num_rows}}
  end

  def normalize_execution_result(result), do: {:ok, normalize_result(result)}

  @impl true
  def normalize_error(%Selecto.Error{} = error), do: Selecto.Error.normalize(error)

  # Returned errors carry a stable category and PostgreSQL error code, never the
  # server message, detail, hint, SQL text or bound parameters: those can echo
  # other tenants' values (for example a unique-violation detail) or the query.
  def normalize_error(%Postgrex.Error{} = error) do
    native = Map.get(error, :postgres) || %{}
    code = Map.get(native, :code)
    category = normalize_error_category(code || Map.get(native, :pg_code))

    Selecto.Error.query_error(safe_query_error_message(category), nil, [], %{
      adapter: :postgresql,
      category: category,
      code: if(is_atom(code), do: code),
      sqlstate: safe_sqlstate(Map.get(native, :pg_code)),
      constraint: Map.get(native, :constraint),
      column: Map.get(native, :column),
      recoverable?: category in [:unique_violation, :foreign_key_violation, :not_null_violation]
    })
  end

  def normalize_error(%DBConnection.ConnectionError{}), do: safe_connection_error()

  def normalize_error({:query_exception, module, _message}) when is_atom(module),
    do: safe_exception_error(module)

  def normalize_error({:connection_exit, _reason}) do
    Selecto.Error.connection_error("PostgreSQL connection exited", %{
      adapter: :postgresql,
      category: :connection_exit
    })
  end

  def normalize_error(%{__exception__: true, __struct__: module}),
    do: safe_exception_error(module)

  def normalize_error(reason), do: Selecto.Error.from_reason(reason)

  defp safe_exception(%Postgrex.Error{} = error), do: normalize_error(error)
  defp safe_exception(%DBConnection.ConnectionError{}), do: safe_connection_error()
  defp safe_exception(%{__struct__: module}), do: safe_exception_error(module)

  defp safe_connection_error do
    Selecto.Error.connection_error("PostgreSQL connection failed", %{
      adapter: :postgresql,
      category: :connection_error
    })
  end

  defp safe_exception_error(module) do
    Selecto.Error.query_error("PostgreSQL query failed", nil, [], %{
      adapter: :postgresql,
      category: :query_exception,
      exception: inspect(module)
    })
  end

  defp safe_query_error_message(:unique_violation),
    do: "PostgreSQL rejected the query: unique constraint violated"

  defp safe_query_error_message(:foreign_key_violation),
    do: "PostgreSQL rejected the query: foreign key constraint violated"

  defp safe_query_error_message(:not_null_violation),
    do: "PostgreSQL rejected the query: not-null constraint violated"

  defp safe_query_error_message(:check_violation),
    do: "PostgreSQL rejected the query: check constraint violated"

  defp safe_query_error_message(_category), do: "PostgreSQL query failed"

  defp safe_sqlstate(<<_::binary-size(5)>> = sqlstate), do: sqlstate
  defp safe_sqlstate(_sqlstate), do: nil

  @impl true
  def connect(%Selecto.Runtime.Context{adapter: __MODULE__} = context), do: {:ok, context}

  def connect({:pool, _} = pool_ref), do: {:ok, pool_ref}

  def connect(connection) when is_pid(connection) do
    if Process.alive?(connection),
      do: {:ok, connection},
      else: {:error, {:invalid_connection, connection}}
  end

  def connect(connection) when is_atom(connection) and not is_nil(connection) do
    if valid_named_connection?(connection),
      do: {:ok, connection},
      else: {:error, {:invalid_connection, connection}}
  end

  def connect(%DBConnection{} = connection), do: {:ok, connection}

  def connect(opts) when is_map(opts), do: connect(Map.to_list(opts))

  def connect(opts) when is_list(opts) do
    cond do
      not Keyword.keyword?(opts) ->
        {:error, {:invalid_connection_options, :expected_keyword_list}}

      Keyword.has_key?(opts, :url) ->
        {:error, {:invalid_connection_options, :url_option_not_supported}}

      not read_only_setting_valid?() ->
        {:error, {:invalid_configuration, :read_only_reads}}

      not read_deadline_setting_valid?() ->
        {:error, {:invalid_configuration, :read_deadline}}

      true ->
        context_keys = Selecto.DBContext.keys()

        if Enum.any?(context_keys, &Keyword.has_key?(opts, &1)) do
          config = Selecto.DBContext.declaration!(Keyword.take(opts, context_keys))

          with {:ok, connection} <- connect_with_jsonb_options(Keyword.drop(opts, context_keys)) do
            {:ok,
             Selecto.Runtime.Context.new(__MODULE__, connection, %{db_context_config: config})}
          end
        else
          connect_with_jsonb_options(opts)
        end
    end
  rescue
    error in Selecto.Error -> {:error, error}
  end

  def connect(_other),
    do: {:error, {:invalid_connection_options, :expected_options_or_connection}}

  defp connect_with_jsonb_options(opts) do
    raw_jsonb? = Keyword.get(opts, :raw_jsonb, false)
    types = Keyword.get(opts, :types, SelectoDBPostgreSQL.RawJSONBTypes)

    cond do
      raw_jsonb? not in [true, false] ->
        {:error, {:invalid_connection_options, :raw_jsonb}}

      raw_jsonb? and types != SelectoDBPostgreSQL.RawJSONBTypes ->
        {:error, {:invalid_connection_options, :raw_jsonb_types_conflict}}

      true ->
        opts = Keyword.delete(opts, :raw_jsonb)

        opts =
          if raw_jsonb?,
            do: Keyword.put(opts, :types, SelectoDBPostgreSQL.RawJSONBTypes),
            else: opts

        connect_postgrex(opts)
    end
  end

  @impl true
  def disconnect(%Selecto.Runtime.Context{connection: connection}), do: disconnect(connection)

  def disconnect(connection) when is_pid(connection) do
    if Process.alive?(connection), do: GenServer.stop(connection)
    :ok
  end

  def disconnect(_connection), do: :ok

  # DBConnection's per-call timeout when none is given. Before this adapter
  # enforced Selecto's `:timeout` itself it applied to every `Selecto.execute/2`
  # query, firing before Selecto's 30 second task timeout.
  @postgrex_default_timeout 15_000

  @doc """
  Executes a statement.

  With an integer `timeout: milliseconds` option (the time `Selecto.execute/2`
  has left, see `supports?(:execute_timeout)`) the statement is abandoned and
  `{:error, reason}` returned once the shorter of that time and the driver
  timeout that applies without it has elapsed: Postgrex's 15 second default,
  or the repository's configured `:timeout` for an Ecto repository. A Selecto
  read with no time zone set is bounded by its own time alone.

  A Selecto read's timeout, when the caller asked for one, is the server's
  `statement_timeout`, local to the read, on any connection: nothing kills it,
  so a transaction the host holds goes on. Selecto's default (the options carry
  `selecto_default_timeout: true`) is the driver's timeout only, unless
  `config :selecto_db_postgresql, read_deadline: :always`.

  A host's own statement on a connection the calling process already holds
  checked out (a `%DBConnection{}`, or an Ecto repository inside a transaction
  or checkout) runs under its checkout's deadline, which ignores a per-call
  timeout, so such a statement runs in a separate process that is shut down
  when `timeout` elapses.

  Without an integer `:timeout` the statement runs exactly as before.
  """
  @impl true
  def execute(%Selecto.Runtime.Context{connection: connection} = runtime, query, params, opts) do
    with {:ok, opts} <- Selecto.DBContext.prepare(%{runtime: runtime}, opts) do
      execute(connection, query, params, Keyword.put(opts, :selecto_read, true))
    end
  end

  def execute(connection, query, params, opts) do
    with {:ok, opts} <- raw_context_options(opts),
         do: raw_execute(connection, query, params, opts)
  end

  defp raw_execute(_connection, query, _params, _opts)
       when not (is_binary(query) or is_list(query)) do
    {:error,
     %Selecto.Error{
       type: :query_error,
       message: "PostgreSQL statement must be SQL text",
       details: %{reason: :invalid_statement, adapter: :postgresql}
     }}
  end

  defp raw_execute(connection, query, params, opts) do
    if Selecto.Executor.selecto_read?(opts) do
      with {:ok, query, opts} <- classify_read(query, opts) do
        guarded_read(connection, query, params, opts)
      end
    else
      execute_plain(connection, query, params, opts)
    end
  end

  defp raw_context_options(opts) do
    case scan_context_opts(opts, nil, false) do
      :prefix ->
        Selecto.Tenant.Prefix.error(
          :unsupported_feature,
          "raw adapter SQL cannot apply a tenant prefix"
        )

      {nil, false} ->
        {:ok, opts}

      {true, false} ->
        {:ok, opts}

      {true, true} ->
        {:ok, Keyword.delete(opts, :db_context)}

      _other ->
        Selecto.DBContext.prepare(%{adapter: __MODULE__}, opts)
    end
  end

  defp scan_context_opts([], has_selecto?, has_db?), do: {has_selecto?, has_db?}
  defp scan_context_opts([{:prefix, _} | _], _, _), do: :prefix

  defp scan_context_opts([{:selecto_db_context, value} | rest], nil, has_db?) do
    if value,
      do: scan_context_opts(rest, true, has_db?),
      else: scan_context_opts(rest, false, true)
  end

  defp scan_context_opts([{:db_context, value} | rest], has_selecto?, _has_db?)
       when not is_nil(value),
       do: scan_context_opts(rest, has_selecto?, true)

  defp scan_context_opts([_ | rest], has_selecto?, has_db?),
    do: scan_context_opts(rest, has_selecto?, has_db?)

  # what a read is, from what Selecto's executor said about its compile.
  #
  # `:generated`: every part of it is Selecto's. `:mixed`: Selecto built it and
  # it carries a host fragment, kept verbatim. Both name the relations their
  # domains declare a schema for with it (prepare_read/2). `:hand_built`: the
  # text is wholly the host's, runs as written, and must be a read by its
  # first word.
  defp classify_read(query, opts) do
    kind = read_kind(opts)
    opts = Keyword.put(opts, :selecto_read_kind, kind)

    case {kind, Keyword.get(opts, :selecto_qualified_relations)} do
      {:hand_built, _relations} ->
        with :ok <- hand_built_read(query), do: {:ok, query, opts}

      {_kind, %{} = relations} when map_size(relations) > 0 ->
        case DeclaredSchema.qualify(query, relations) do
          {:ok, query} -> {:ok, query, opts}
          {:error, %Error{} = error} -> {:error, read_refusal(error)}
        end

      _undeclared ->
        {:ok, query, opts}
    end
  end

  @doc false
  @impl true
  def qualify_tenant_prefix(selecto, sql) do
    with {:ok, relations} <- DeclaredSchema.relations(selecto) do
      case DeclaredSchema.qualify(sql, relations) do
        {:ok, qualified} -> {:ok, qualified}
        {:error, %Error{} = error} -> {:error, read_refusal(error)}
      end
    else
      {:error, %Error{} = error} -> {:error, read_refusal(error)}
      {:error, %Selecto.Error{}} = error -> error
    end
  end

  @doc false
  # Before a read compiles (Selecto.Executor.prepare_read/1): the schemas its
  # domains declare for its relations (SelectoDBPostgreSQL.DeclaredSchema).
  # Nothing is read from the database.
  def prepare_read(%{domain: domain} = selecto, _connection) when is_map(domain) do
    case DeclaredSchema.relations(selecto) do
      {:ok, relations} when map_size(relations) == 0 ->
        {:ok, selecto}

      {:ok, relations} ->
        set = (Map.get(selecto, :set) || %{}) |> Map.put(:qualified_relations, relations)
        {:ok, %{selecto | set: set}}

      {:error, %Error{} = error} ->
        {:error, read_refusal(error)}

      {:error, %Selecto.Error{}} = error ->
        error
    end
  end

  def prepare_read(selecto, _connection), do: {:ok, selecto}

  defp read_kind(opts) do
    cond do
      Keyword.get(opts, :selecto_raw_sql) == true -> :mixed
      Keyword.get(opts, :selecto_generated) == true -> :generated
      true -> :hand_built
    end
  end

  defp hand_built_read(query) do
    with {:error, %Error{} = error} <- HandBuilt.read(query) do
      {:error, read_refusal(error)}
    end
  end

  defp execute_plain(connection, query, params, opts) do
    case Keyword.get(opts, :timeout) do
      timeout when is_integer(timeout) and timeout >= 0 ->
        execute_within(connection, query, params, opts, timeout)

      _other ->
        execute_statement(connection, query, params, opts)
    end
  end

  # A Selecto read (marked by Selecto's executor, Selecto.Executor.selecto_read?/1)
  # runs on one checked-out connection. The server's transaction status decides
  # its shape (DBConnection.status/1, so a raw BEGIN is the host's too):
  #
  # - idle, generated, no deadline asked for: the query alone, autocommit;
  # - idle otherwise (hand-built or mixed text, or a deadline): one simple query
  #   begins the transaction (READ ONLY unless it locks rows) and sets the
  #   read's statement_timeout, then the query, ROLLBACK;
  # - in the host's transaction: the query as the host's own statement, with a
  #   deadline that was asked for set before it and put back after it.
  #
  # client_encoding is read from the driver's ParameterStatus (session_encoding/2).
  #
  # A connection the host holds is never cancelled by killing a process: that
  # abandons an unread reply. A deadline that was asked for is the server's
  # statement_timeout (read_deadline/1), so the reply is consumed and the
  # host's transaction survives.
  defp guarded_read(%DBConnection{} = connection, query, params, opts) do
    run_guarded_read(
      &query_postgrex(connection, &1, &2, opts),
      &guard_statement(connection, &1, &2),
      DBConnection.status(connection) != :idle,
      query,
      params,
      connection_plan(read_plan(opts), connection)
    )
  end

  defp guarded_read({:pool, pool_ref} = connection, query, params, opts) do
    if own_pool_reference?(pool_ref) or unnamed_pool_read?(pool_ref, opts) do
      case resolve_live_pool_pid(pool_ref) do
        {:ok, pool_pid} -> guarded_checkout(pool_pid, query, params, opts)
        {:error, reason} -> {:error, reason}
      end
    else
      unchecked_read(connection, query, params, opts)
    end
  end

  defp guarded_read(connection, query, params, opts) when is_pid(connection) do
    if Process.alive?(connection),
      do: guarded_checkout(connection, query, params, opts),
      else: {:error, {:invalid_connection, connection}}
  end

  defp guarded_read(connection, query, params, opts)
       when is_atom(connection) and not is_nil(connection) do
    cond do
      not valid_named_connection?(connection) ->
        {:error, {:invalid_connection, connection}}

      ecto_repo?(connection) ->
        guarded_ecto_read(connection, query, params, opts)

      named_postgrex_connection?(connection) ->
        guarded_checkout(connection, query, params, opts)

      true ->
        # A module with query/2 alone is no Postgrex pool:
        # execute_module_connection/4 hands it to the driver, which exits, so
        # the read refuses. It never reaches the module's query/2.
        run_guarded_read(
          &execute_module_connection(connection, &1, &2, opts),
          &execute_module_connection(connection, &1, &2, opts),
          transaction_open?(&execute_module_connection(connection, &1, &2, opts)),
          query,
          params,
          read_plan(opts)
        )
    end
  end

  defp guarded_read(connection, query, params, opts),
    do: unchecked_read(connection, query, params, opts)

  defp unchecked_read(connection, query, params, opts) do
    if opts[:selecto_db_context],
      do: {:error, Selecto.DBContext.error(:db_context_refused)},
      else: execute_plain(connection, query, params, opts)
  end

  defp guarded_checkout(connection, query, params, opts) do
    opts =
      case Keyword.get(opts, :timeout) do
        timeout when is_integer(timeout) and timeout >= 0 ->
          bounded_opts(opts, timeout, driver_limit(opts, @postgrex_default_timeout))

        _other ->
          opts
      end

    server_deadline? = server_deadline?(opts)
    checkout_opts = client_cut(opts, server_deadline?)

    fast_generated? =
      not server_deadline? and
        Keyword.get(opts, :selecto_read_kind, :generated) == :generated and
        is_nil(Keyword.get(opts, :selecto_db_context)) and
        Keyword.get(opts, :selecto_explain) in [nil, ""]

    DBConnection.run(
      connection,
      fn checked_out ->
        if fast_generated? do
          run_fast_generated_read(checked_out, query, params, opts)
        else
          run_checkout_guarded_read(checked_out, query, params, opts)
        end
      end,
      checkout_opts
    )
  rescue
    exception -> {:error, safe_exception(exception)}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp run_fast_generated_read(checked_out, query, params, opts) do
    case fast_idle_utf8_state(checked_out) do
      :ok ->
        statement = normalize_query(query)
        read_result(run_postgrex_statement(checked_out, statement, params, opts))

      {:error, _} = error ->
        error

      :fallback ->
        run_checkout_guarded_read(checked_out, query, params, opts)
    end
  end

  defp run_checkout_guarded_read(checked_out, query, params, opts) do
    in_transaction? = DBConnection.status(checked_out) != :idle

    run_guarded_read(
      &query_postgrex(checked_out, &1, &2, opts),
      &guard_statement(checked_out, &1, &2),
      in_transaction?,
      query,
      params,
      connection_plan(read_plan(opts), checked_out)
    )
  end

  # Reads Postgrex's status and ParameterStatus directly from the caller-owned
  # DBConnection.Holder ETS table during checkout, avoiding two extra
  # DBConnection.Holder.handle/4 dispatches on the idle generated read hot path.
  # Falls back to DBConnection.status/1 + Postgrex.parameters/1 on any mismatch.
  defp fast_idle_utf8_state(%DBConnection{
         pool_ref: {:pool_ref, _pool, _ref, _deadline, holder, lock}
       }) do
    case :ets.lookup(holder, :conn) do
      [
        {:conn, _conn, Postgrex.Protocol,
         %Postgrex.Protocol{postgres: :idle, parameters: params_ref}, ^lock, _connected_at,
         _deadline, :ok}
      ]
      when is_reference(params_ref) ->
        case Postgrex.Parameters.fetch(params_ref) do
          {:ok, %{"client_encoding" => encoding} = pg_params} when is_binary(encoding) ->
            case pg_params do
              %{"TimeZone" => tz} when is_binary(tz) ->
                Selecto.ReadClock.record_session_timezone(tz)

              _ ->
                :ok
            end

            local_utf8(encoding)

          _other ->
            :fallback
        end

      _other ->
        :fallback
    end
  rescue
    ArgumentError -> :fallback
  end

  defp fast_idle_utf8_state(_checked_out), do: :fallback

  defp fast_postgrex_parameters(
         %DBConnection{pool_ref: {:pool_ref, _pool, _ref, _deadline, holder, lock}} = connection,
         opts
       ) do
    case :ets.lookup(holder, :conn) do
      [
        {:conn, _conn, Postgrex.Protocol, %Postgrex.Protocol{parameters: params_ref}, ^lock,
         _connected_at, _deadline, :ok}
      ]
      when is_reference(params_ref) ->
        case Postgrex.Parameters.fetch(params_ref) do
          {:ok, pg_params} -> pg_params
          :error -> Postgrex.parameters(connection, Keyword.take(opts, [:timeout, :deadline]))
        end

      _other ->
        Postgrex.parameters(connection, Keyword.take(opts, [:timeout, :deadline]))
    end
  rescue
    ArgumentError -> Postgrex.parameters(connection, Keyword.take(opts, [:timeout, :deadline]))
  end

  defp fast_postgrex_parameters(connection, opts),
    do: Postgrex.parameters(connection, Keyword.take(opts, [:timeout, :deadline]))

  # The checkout's own limit comes after the server's, so a read that times out
  # ends by statement_timeout, on a connection that stays; only a server that
  # does not answer at all reaches this, and then the connection goes.
  @client_grace 5_000

  #
  # A read with no server deadline (server_deadline?/1) has only this limit,
  # so it gets no grace: the driver ends it, and the connection with it.
  # Selecto's own checkout limit (driver_limit/2) already has its grace.
  defp client_cut(opts), do: client_cut(opts, server_deadline?(opts))

  defp client_cut(opts, server_deadline?) do
    case Keyword.get(opts, :selecto_checkout_timeout) do
      nil ->
        grace = if server_deadline?, do: @client_grace, else: 0
        extract_checkout_opts(opts, grace, [])

      timeout ->
        opts |> Keyword.take([:queue_target, :queue_interval]) |> Keyword.put(:timeout, timeout)
    end
  end

  defp extract_checkout_opts([], _grace, acc), do: :lists.reverse(acc)

  defp extract_checkout_opts([{key, value} | rest], grace, acc)
       when key in [:timeout, :deadline] and is_integer(value) do
    extract_checkout_opts(rest, grace, [{key, value + grace} | acc])
  end

  defp extract_checkout_opts([{key, _} = pair | rest], grace, acc)
       when key in [:timeout, :deadline, :queue_target, :queue_interval] do
    extract_checkout_opts(rest, grace, [pair | acc])
  end

  defp extract_checkout_opts([_ | rest], grace, acc),
    do: extract_checkout_opts(rest, grace, acc)

  # A read with no zone set runs under Selecto's budget alone: in the
  # transaction of its clock, whose checkout carries it, or without one, with
  # the same limit in `selecto_checkout_timeout`.
  defp driver_limit(opts, limit) do
    if opts[:selecto_checkout_timeout] || opts[:selecto_read_clock_owned], do: nil, else: limit
  end

  # a last resort, when a read's own transaction could not be ended:
  # visible to the holder, whose next statement fails.
  defp close_connection(%DBConnection{pool_ref: pool_ref}) do
    error = DBConnection.ConnectionError.exception("Selecto could not undo a read")
    _ = DBConnection.Holder.disconnect(pool_ref, error)
    :ok
  end

  defp connection_plan(plan, %DBConnection{} = connection) do
    Map.merge(plan, %{
      connection: connection,
      status: fn -> DBConnection.status(connection) end,
      close: fn -> close_connection(connection) end,
      parameters: fn -> Postgrex.parameters(connection) end
    })
  end

  # Unknown status is conservative: an opening may already have run BEGIN.
  defp connection_plan(plan, nil), do: plan

  defp guarded_ecto_read(repo, query, params, opts) do
    {_checked_out?, repo_timeout} = ecto_execution_context(repo)

    opts =
      case Keyword.get(opts, :timeout) do
        timeout when is_integer(timeout) and timeout >= 0 ->
          bounded_opts(opts, timeout, driver_limit(opts, repo_timeout))

        _other ->
          opts
      end

    repo.checkout(
      fn ->
        in_transaction? = ecto_in_transaction?(repo)

        run_guarded_read(
          &execute_ecto_query(repo, &1, &2, Keyword.take(opts, [:timeout])),
          fn sql, params ->
            if opts[:selecto_db_context],
              do: execute_ecto_guard(repo, sql, params, Keyword.take(opts, [:timeout])),
              else: execute_ecto_query(repo, sql, params, Keyword.take(opts, [:timeout]))
          end,
          in_transaction?,
          query,
          params,
          connection_plan(read_plan(opts), ecto_connection(repo))
        )
      end,
      # A checked-out connection runs under its checkout's deadline.
      if(opts[:selecto_checkout_timeout],
        do: client_cut(opts),
        else: Keyword.take(opts, [:timeout])
      )
    )
  rescue
    exception -> {:error, safe_exception(exception)}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp run_guarded_read(execute, guard, true, query, params, plan) do
    owned? = plan.clock_owned?

    protected? =
      owned? and (plan.kind != :generated or not is_nil(plan.deadline)) and
        (plan.kind != :generated or read_only?(query))

    plan = Map.put(plan, :read_only?, protected?)
    # In the host's transaction nothing would stop a write, so hand-built text
    # whose words could write refuses before anything is sent.
    with :ok <- if(owned?, do: :ok, else: host_hand_built(query, plan)),
         {:ok, ms} <- remaining(plan),
         {:ok, prior} <- open_host_read(guard, ms, plan) do
      with {:ok, result} <- read_result(execute.(plan.prefix <> text(query), params)),
           :ok <- restore_deadline(guard, prior) do
        {:ok, result}
      end
    end
  end

  defp run_guarded_read(execute, guard, false, query, params, plan) do
    with {:ok, ms} <- remaining(plan),
         :ok <- session_encoding(guard, plan) do
      if is_nil(ms) and plan.kind == :generated and is_nil(plan.db_context),
        do: read_result(execute.(plan.prefix <> text(query), params)),
        else: framed_read(execute, guard, query, params, plan, ms)
    end
  end

  # A read in a transaction of its own: a deadline is local to it
  # (statement_timeout, gone at ROLLBACK), and hand-built or mixed text cannot
  # write (READ ONLY). A generated read is READ ONLY here too, unless it locks
  # rows or `read_only_reads: false`. A read that cannot be ended closes the
  # connection, as the last resort.
  defp framed_read(execute, guard, query, params, plan, ms) do
    read_only? = plan.kind != :generated or read_only?(query)

    result =
      try do
        with :ok <- open_read(guard, read_only?, if(plan.db_context, do: nil, else: ms)),
             :ok <- context_admission(guard, Map.put(plan, :context_timeout, ms), true) do
          read_result(execute.(plan.prefix <> text(query), params))
        end
      rescue
        exception ->
          undo_read(guard, plan)
          reraise exception, __STACKTRACE__
      catch
        kind, reason ->
          undo_read(guard, plan)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end

    case undo_read(guard, plan) do
      :ok -> result
      failure -> if match?({:ok, _}, result), do: failure, else: result
    end
  end

  defp undo_read(guard, plan) do
    if Map.get(plan, :status, fn -> :unknown end).() == :idle do
      :ok
    else
      case guard.(control("ROLLBACK"), []) do
        {:ok, _} ->
          :ok

        {:error, _} = failure ->
          Map.get(plan, :close, fn -> :ok end).()
          failure
      end
    end
  end

  defp text(query), do: IO.iodata_to_binary(query)

  @encoding_column "CAST(pg_catalog.pg_client_encoding() AS pg_catalog.text) AS selecto_guard_encoding"

  # The session's client_encoding, from the value the server reports to
  # the driver: Postgrex keeps ParameterStatus current through SET, RESET,
  # ROLLBACK and reconnect, so this costs no round trip. A connection that does
  # not expose it (a custom module, an Ecto repository whose connection cannot
  # be found) is asked.
  defp session_encoding(guard, plan) do
    case local_encoding(plan) do
      {:ok, encoding} -> local_utf8(encoding)
      :unknown -> server_encoding(guard)
    end
  end

  defp local_encoding(%{parameters: parameters}) when is_function(parameters, 0) do
    case parameters.() do
      %{"client_encoding" => encoding} = params when is_binary(encoding) ->
        if is_binary(params["TimeZone"]) and
             function_exported?(Selecto.ReadClock, :record_session_timezone, 1) do
          Selecto.ReadClock.record_session_timezone(params["TimeZone"])
        end

        {:ok, encoding}

      _other ->
        :unknown
    end
  rescue
    _exception -> :unknown
  catch
    :exit, _reason -> :unknown
  end

  defp local_encoding(_plan), do: :unknown

  # ParameterStatus can preserve an accepted alias such as UNICODE, whereas
  # pg_client_encoding() always returns its canonical name.
  defp local_utf8("UTF8"), do: :ok
  defp local_utf8("UNICODE"), do: :ok
  defp local_utf8("utf8"), do: :ok
  defp local_utf8("unicode"), do: :ok

  defp local_utf8(encoding) do
    if utf8_name?(encoding), do: :ok, else: utf8(:refused)
  end

  defp utf8_name?(encoding),
    do: String.downcase(String.replace(encoding, ~r/[^a-zA-Z0-9]/, "")) in ["utf8", "unicode"]

  defp server_encoding(guard) do
    case guard.("SELECT " <> @encoding_column, []) do
      {:ok, %{rows: [[encoding]]}} -> utf8(encoding)
      {:error, _} = error -> error
      _unreadable -> {:error, read_refusal(session_unreadable())}
    end
  end

  defp open_read(guard, read_only?, ms) do
    opening = %ReadOpening{read_only?: read_only?, timeout: ms}

    case guard.(opening, []) do
      {:ok, _} -> :ok
      {:error, _} = error -> error
    end
  end

  # This fixed opening has no host SQL or parameter values. Sending its bounded
  # integer deadline as a literal lets Postgrex use the simple protocol, rather
  # than waiting for a Describe reply just to discover that $1 is text.
  defp read_opening_sql(%ReadOpening{read_only?: read_only?, timeout: ms})
       when is_boolean(read_only?) and (is_nil(ms) or (is_integer(ms) and ms > 0)) do
    begin = if read_only?, do: "BEGIN READ ONLY", else: "BEGIN"

    if ms,
      do:
        begin <>
          "; SELECT " <>
          deadline_sql("'" <> Integer.to_string(ms) <> "'") <>
          " AS selecto_guard_deadline",
      else: begin
  end

  # In the host's transaction, with a deadline: the encoding check and the
  # read's statement_timeout, set local to the transaction, in one statement;
  # the prior value comes back with restore_deadline/2. Without one nothing is
  # sent when the driver knows the encoding.
  defp open_host_read(guard, ms, %{db_context: context} = plan) when not is_nil(context) do
    context = Map.put(context, :read_only?, Map.get(plan, :read_only?, false))

    with {:ok, _} = ok <-
           SelectoDBPostgreSQL.DBContext.host_read(guard, context, Map.get(plan, :connection), ms) do
      record_plan_timezone(plan)
      ok
    end
  end

  defp open_host_read(guard, ms, %{read_only?: true} = plan) do
    # Arm the clock's own transaction in the same statement as its deadline.
    # A plain generated read needs neither setting and retains its wire shape.
    with {:ok, _} = ok <-
           open_host_read(
             guard,
             ms,
             ", pg_catalog.set_config('transaction_read_only', 'on', true)"
           ) do
      record_plan_timezone(plan)
      ok
    end
  end

  defp open_host_read(guard, nil, plan) when is_map(plan) do
    with :ok <- session_encoding(guard, plan), do: {:ok, nil}
  end

  defp open_host_read(guard, ms, plan) when is_map(plan) do
    with {:ok, _} = ok <- open_host_read(guard, ms) do
      record_plan_timezone(plan)
      ok
    end
  end

  defp open_host_read(guard, ms, read_only_sql) when is_binary(read_only_sql) do
    {columns, params} =
      if ms,
        do:
          {", pg_catalog.current_setting('statement_timeout') AS selecto_guard_deadline_prior, " <>
             deadline_sql("$1") <> " AS selecto_guard_deadline", [Integer.to_string(ms)]},
        else: {"", []}

    case guard.("SELECT " <> @encoding_column <> columns <> read_only_sql, params) do
      {:ok, %{rows: [[encoding | rest]]}} ->
        with :ok <- utf8(encoding),
             do: prior_read_deadline(if(read_only_sql == "", do: rest, else: Enum.drop(rest, -1)))

      {:error, _} = error ->
        error

      _unreadable ->
        {:error, read_refusal(session_unreadable())}
    end
  end

  defp open_host_read(guard, ms), do: open_host_read(guard, ms, "")

  defp record_plan_timezone(%{parameters: parameters}) when is_function(parameters, 0) do
    case parameters.() do
      %{"TimeZone" => zone} when is_binary(zone) ->
        if function_exported?(Selecto.ReadClock, :record_session_timezone, 1) do
          Selecto.ReadClock.record_session_timezone(zone)
        end

        :ok

      _other ->
        :ok
    end
  rescue
    _exception -> :ok
  catch
    :exit, _reason -> :ok
  end

  defp record_plan_timezone(_plan), do: :ok

  defp prior_read_deadline([prior, _armed]) when is_binary(prior), do: {:ok, prior}
  defp prior_read_deadline([]), do: {:ok, nil}
  defp prior_read_deadline(_unreadable), do: {:error, read_refusal(session_unreadable())}

  defp restore_deadline(_guard, nil), do: :ok

  defp restore_deadline(guard, prior) do
    case guard.(
           "SELECT pg_catalog.set_config('statement_timeout', $1::pg_catalog.text, true) " <>
             "AS selecto_guard_deadline",
           [prior]
         ) do
      {:ok, _} -> :ok
      {:error, _} = error -> error
    end
  end

  # SQL arming a read's deadline, `param` in milliseconds, local to the current
  # transaction. A shorter statement_timeout of the host's stands.
  @current_timeout "CAST(pg_catalog.current_setting('statement_timeout') AS pg_catalog.interval)"

  defp deadline_sql(param) do
    wanted = "CAST(pg_catalog.concat(#{param}::pg_catalog.text, ' ms') AS pg_catalog.interval)"

    "pg_catalog.set_config('statement_timeout', CASE WHEN #{@current_timeout} " <>
      "OPERATOR(pg_catalog.=) CAST('0' AS pg_catalog.interval) OR #{@current_timeout} " <>
      "OPERATOR(pg_catalog.>) #{wanted} THEN #{param}::pg_catalog.text " <>
      "ELSE pg_catalog.current_setting('statement_timeout') END, true)"
  end

  defp utf8("UTF8"), do: :ok

  defp utf8(_encoding),
    do:
      {:error,
       read_refusal(
         Error.new(
           :query_enforcement,
           "PostgreSQL the session's client_encoding is not UTF8: parameters would be misread",
           details: %{
             code: :query_rule_not_evaluable,
             reason: :client_encoding,
             adapter: :postgresql
           }
         )
       )}

  defp session_unreadable,
    do:
      Error.new(:query_enforcement, "PostgreSQL cannot read the session state",
        details: %{
          code: :query_rule_not_evaluable,
          reason: :session_state_unavailable,
          adapter: :postgresql
        }
      )

  defp host_hand_built(query, %{kind: :hand_built}) do
    with {:error, %Error{} = error} <- HandBuilt.host_transaction(query) do
      {:error, read_refusal(error)}
    end
  end

  defp host_hand_built(_query, _plan), do: :ok

  # How long this read may still run, in milliseconds, or nil with no deadline.
  defp remaining(%{deadline: nil}), do: {:ok, nil}

  defp remaining(%{deadline: deadline, timeout: timeout}) do
    case deadline - System.monotonic_time(:millisecond) do
      ms when ms > 0 ->
        {:ok, ms}

      _spent ->
        {:error,
         DBConnection.ConnectionError.exception(
           "PostgreSQL statement exceeded its timeout of #{timeout}ms"
         )}
    end
  end

  # A generated read is READ ONLY only inside
  # the transaction its deadline needs (framed_read/6), and `config
  # :selecto_db_postgresql, read_only_reads: false` turns that off too. A read
  # that locks rows cannot be READ ONLY.
  defp read_only?(query), do: read_only_reads() and not HandBuilt.row_lock?(query)

  # Anything but false keeps reads read-only; connect/1 refuses a bad value.
  defp read_only_reads,
    do: Application.get_env(:selecto_db_postgresql, :read_only_reads, true) != false

  defp read_only_setting_valid?,
    do: Application.get_env(:selecto_db_postgresql, :read_only_reads, true) in [true, false]

  # A read that wrote refuses, typed. Whatever else a read fails with is the
  # driver's answer, as written.
  defp read_result({:error, %Postgrex.Error{postgres: %{code: :read_only_sql_transaction}}}),
    do: {:error, read_refusal(read_wrote())}

  defp read_result(result), do: result

  defp read_wrote do
    Error.new(:query_enforcement, "PostgreSQL refuses a read that tried to write",
      details: %{code: :query_rule_not_evaluable, reason: :read_only_read, adapter: :postgresql}
    )
  end

  defp read_plan(opts) do
    {deadline, timeout} = read_deadline(opts)

    %{
      prefix: Keyword.get(opts, :selecto_explain, ""),
      kind: Keyword.get(opts, :selecto_read_kind, :generated),
      deadline: deadline,
      timeout: timeout,
      db_context: Keyword.get(opts, :selecto_db_context),
      clock_owned?: Keyword.get(opts, :selecto_read_clock_owned, false)
    }
  end

  defp context_admission(guard, plan, own?) do
    SelectoDBPostgreSQL.DBContext.admit(
      guard,
      context_with_timeout(plan),
      own?,
      Map.get(plan, :connection)
    )
  end

  defp context_with_timeout(%{db_context: nil}), do: nil

  defp context_with_timeout(plan),
    do: Map.put(plan.db_context, :timeout, Map.get(plan, :context_timeout))

  # The server deadline of a read (statement_timeout), sent only when one was
  # asked for: the caller's `:timeout`, or every read
  # under `config :selecto_db_postgresql, read_deadline: :always`. Selecto's
  # own default arrives marked (`selecto_default_timeout: true`) and is then
  # left to the driver's timeout (client_cut/1).
  defp read_deadline(opts) do
    case server_deadline?(opts) and Keyword.get(opts, :timeout) do
      timeout when is_integer(timeout) and timeout >= 0 ->
        deadline = System.monotonic_time(:millisecond) + timeout

        case Keyword.get(opts, :deadline) do
          existing when is_integer(existing) -> {min(existing, deadline), timeout}
          _other -> {deadline, timeout}
        end

      _none ->
        {nil, nil}
    end
  end

  defp server_deadline?(opts),
    do: Keyword.get(opts, :selecto_default_timeout) != true or read_deadline_setting() == :always

  defp read_deadline_setting,
    do: Application.get_env(:selecto_db_postgresql, :read_deadline, :explicit)

  defp read_deadline_setting_valid?, do: read_deadline_setting() in [:explicit, :always]

  @doc """
  EXPLAIN of a Selecto read (`explain` the prefix, "EXPLAIN (...) "): the
  statement runs exactly as the read itself would.
  """
  def explain_read(connection, query, params, explain, opts) do
    execute(connection, query, params, Keyword.put(opts, :selecto_explain, explain))
  end

  defp with_checkout(%DBConnection{} = connection, fun),
    do:
      fun.(&guard_statement(connection, &1, &2), DBConnection.status(connection) == :transaction)

  defp with_checkout({:pool, pool_ref}, fun) do
    case resolve_live_pool_pid(pool_ref) do
      {:ok, pool_pid} -> with_checkout(pool_pid, fun)
      {:error, reason} -> {:error, reason}
    end
  end

  defp with_checkout(connection, fun) when is_pid(connection), do: checkout_run(connection, fun)

  defp with_checkout(connection, fun) when is_atom(connection) and not is_nil(connection) do
    cond do
      ecto_repo?(connection) ->
        connection.checkout(fn ->
          fun.(&execute_ecto_query(connection, &1, &2), ecto_in_transaction?(connection))
        end)

      named_postgrex_connection?(connection) ->
        checkout_run(connection, fun)

      true ->
        guard = &execute_module_connection(connection, &1, &2, [])
        fun.(guard, transaction_open?(guard))
    end
  rescue
    exception -> {:error, safe_exception(exception)}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp with_checkout(connection, fun), do: fun.(&guard_statement(connection, &1, &2), false)

  defp checkout_run(connection, fun) do
    DBConnection.run(connection, fn checked_out ->
      fun.(
        &query_postgrex(checked_out, &1, &2, []),
        DBConnection.status(checked_out) == :transaction
      )
    end)
  rescue
    exception -> {:error, safe_exception(exception)}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  # The statements Selecto runs around a read or write (a read's opening, its
  # deadline put back, a write's facts) go through the same traced driver call
  # as the statement itself; their result columns carry the `selecto_guard_`
  # tag, so a certification harness can recognise exactly these receipts.
  defp guard_statement(connection, sql, params),
    do: guard_statement_run(connection, sql, params)

  defp guard_statement_run({:pool, pool_ref}, sql, params) do
    case resolve_live_pool_pid(pool_ref) do
      {:ok, pool_pid} -> guard_statement_run(pool_pid, sql, params)
      {:error, reason} -> {:error, reason}
    end
  end

  defp guard_statement_run(connection, sql, params)
       when is_atom(connection) and not is_nil(connection) do
    if ecto_repo?(connection),
      do: execute_ecto_query(connection, sql, params),
      else: query_postgrex(connection, sql, params, [])
  end

  defp guard_statement_run(connection, sql, params),
    do: query_postgrex(connection, sql, params, [])

  defp read_refusal(%Error{} = error),
    do:
      Selecto.Error.normalize(%Selecto.Error{
        type: error.type,
        message: error.message,
        details: error.details
      })

  defp execute_within({:pool, pool_ref} = connection, query, params, opts, timeout) do
    if own_pool_reference?(pool_ref) do
      execute_statement(
        connection,
        query,
        params,
        bounded_opts(opts, timeout, @postgrex_default_timeout)
      )
    else
      # Another adapter's pool: its execute decides how the timeout applies.
      execute_in_process(fn -> execute_statement(connection, query, params, opts) end, timeout)
    end
  end

  defp execute_within(connection, query, params, opts, timeout)
       when is_atom(connection) and not is_nil(connection) do
    cond do
      not valid_named_connection?(connection) ->
        {:error, {:invalid_connection, connection}}

      ecto_repo?(connection) ->
        execute_ecto_within(connection, query, params, opts, timeout)

      true ->
        query_postgrex(
          connection,
          query,
          params,
          bounded_opts(opts, timeout, @postgrex_default_timeout)
        )
    end
  end

  defp execute_within(connection, query, params, opts, timeout) when is_pid(connection) do
    execute_statement(
      connection,
      query,
      params,
      bounded_opts(opts, timeout, @postgrex_default_timeout)
    )
  end

  # A checked-out connection's deadline is set when it was checked out, and
  # DBConnection ignores the per-call timeout.
  defp execute_within(%DBConnection{} = connection, query, params, opts, timeout) do
    execute_in_process(fn -> query_postgrex(connection, query, params, opts) end, timeout)
  end

  defp execute_within(connection, query, params, opts, _timeout),
    do: execute_statement(connection, query, params, opts)

  defp execute_ecto_within(repo, query, params, opts, timeout) do
    {checked_out?, repo_timeout} = ecto_execution_context(repo)
    opts = bounded_opts(opts, timeout, repo_timeout)

    if checked_out? do
      # Inside a transaction or checkout of the calling process Ecto would run
      # the statement on that connection, whose deadline ignores the per-call
      # timeout. A separate process takes its own connection, as Selecto's
      # task did.
      execute_in_process(fn -> execute_ecto_query(repo, query, params, opts) end, timeout)
    else
      execute_ecto_query(repo, query, params, opts)
    end
  end

  # Whether the calling process holds the repository's connection, and the
  # repository's configured query timeout (Ecto's default is DBConnection's).
  # A direct call through a locally bound literal still lets the compiler
  # resolve the optional module. Capture it at runtime instead.
  defp ecto_execution_context(repo) do
    ecto_adapter = :"Elixir.Ecto.Adapter"
    lookup_meta = Function.capture(ecto_adapter, :lookup_meta, 1)
    meta = lookup_meta.(repo)
    adapter = repo.__adapter__()

    checked_out? =
      module_exports?(adapter, :checked_out?, 1) and adapter.checked_out?(meta)

    repo_timeout =
      case meta do
        %{opts: repo_opts} when is_list(repo_opts) ->
          Keyword.get(repo_opts, :timeout, @postgrex_default_timeout)

        _meta ->
          @postgrex_default_timeout
      end

    {checked_out? == true, repo_timeout}
  rescue
    # A repository that is not running fails the same way when queried.
    _exception -> {false, @postgrex_default_timeout}
  end

  # The driver timeout becomes the shorter of `timeout` and `limit` (the one
  # that applies without `timeout`), and a deadline bounds the whole call,
  # including DBConnection's checkout retries.
  defp bounded_opts(opts, timeout, limit) do
    timeout = if is_integer(limit), do: min(timeout, limit), else: timeout
    deadline = System.monotonic_time(:millisecond) + timeout

    deadline =
      case Keyword.get(opts, :deadline) do
        existing when is_integer(existing) -> min(existing, deadline)
        _other -> deadline
      end

    opts
    |> Keyword.put(:timeout, timeout)
    |> Keyword.put(:deadline, deadline)
  end

  # The options of a statement that the adapter sends for itself: what is left of the
  # caller's `:timeout`. On a connection that the caller holds, the limit of its checkout
  # counts.
  defp call_limit(connection) do
    case Selecto.Executor.call_limit_options() do
      [timeout: timeout] -> bounded_opts([], timeout, default_limit(connection))
      [] -> []
    end
  end

  defp default_limit(connection) do
    if is_atom(connection) and ecto_repo?(connection),
      do: connection |> ecto_execution_context() |> elem(1),
      else: @postgrex_default_timeout
  end

  defp own_pool_reference?(pool_ref) do
    pool_adapter =
      case pool_ref do
        %{adapter: adapter} when is_atom(adapter) -> adapter
        _other -> Selecto.AdapterSupport.default_adapter()
      end

    pool_adapter == __MODULE__
  end

  # A bare pool (`{:pool, pid}`) names no adapter, so the read's own adapter runs
  # it, as transaction/3 does. A context still needs a pool known to be ours.
  defp unnamed_pool_read?(pool_ref, opts),
    do: is_nil(opts[:selecto_db_context]) and not match?(%{adapter: _}, pool_ref)

  # Runs `fun` in a separate process and abandons it when `timeout` elapses.
  defp execute_in_process(fun, timeout) do
    caller = self()
    reply = make_ref()
    callers = [caller | Process.get(:"$callers", [])]

    {pid, monitor} =
      spawn_monitor(fn ->
        Process.put(:"$callers", callers)
        send(caller, {reply, fun.()})
      end)

    receive do
      {^reply, result} ->
        Process.demonitor(monitor, [:flush])
        result

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        {:error, {:connection_exit, reason}}
    after
      timeout ->
        Process.exit(pid, :kill)
        Process.demonitor(monitor, [:flush])

        receive do
          {^reply, _late_result} -> :ok
        after
          0 -> :ok
        end

        {:error,
         DBConnection.ConnectionError.exception(
           "PostgreSQL statement exceeded its timeout of #{timeout}ms"
         )}
    end
  end

  defp execute_statement({:pool, pool_ref}, query, params, opts) do
    case Selecto.ConnectionPool.execute(pool_ref, normalize_query(query), params, opts) do
      {:ok, result} -> {:ok, normalize_result(result)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp execute_statement(connection, query, params, opts) when is_atom(connection) do
    if valid_named_connection?(connection) do
      execute_module_connection(connection, query, params, opts)
    else
      {:error, {:invalid_connection, connection}}
    end
  end

  defp execute_statement(connection, query, params, opts) when is_pid(connection) do
    if Process.alive?(connection),
      do: query_postgrex(connection, query, params, opts),
      else: {:error, {:invalid_connection, connection}}
  end

  defp execute_statement(%DBConnection{} = connection, query, params, opts) do
    query_postgrex(connection, query, params, opts)
  end

  defp execute_statement(connection, _query, _params, _opts),
    do: {:error, {:invalid_connection, connection}}

  # Each column's type, with a domain (or a domain over a domain) resolved to
  # its base type and the base typmod the domain declares, so a domain over
  # varchar(2) reports `character varying(2)`. The walk stops at 16 levels;
  # a type still a domain there is reported unresolved (typtype 'd').
  @column_catalog_sql """
  WITH RECURSIVE walk (attnum, attname, typid, typmod, colloid, depth) AS (
    SELECT a.attnum, a.attname::pg_catalog.text, a.atttypid, a.atttypmod, a.attcollation, 0
    FROM pg_catalog.pg_attribute a
    WHERE a.attrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1::pg_catalog.text)
      AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped
    UNION ALL
    SELECT w.attnum, w.attname, t.typbasetype, t.typtypmod, w.colloid, w.depth OPERATOR(pg_catalog.+) 1
    FROM walk w JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) w.typid
    WHERE t.typtype OPERATOR(pg_catalog.=) 'd' AND w.depth OPERATOR(pg_catalog.<) 16
  )
  SELECT DISTINCT ON (w.attnum)
         w.attname AS selecto_catalog_column,
         pg_catalog.format_type(w.typid, w.typmod) AS selecto_catalog_type,
         t.typtype::pg_catalog.text AS selecto_catalog_typtype,
         COALESCE(c.collisdeterministic, true) AS selecto_catalog_deterministic
  FROM walk w
  JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) w.typid
  LEFT JOIN pg_catalog.pg_collation c ON c.oid OPERATOR(pg_catalog.=) w.colloid
  ORDER BY w.attnum, w.depth DESC
  """

  @impl Selecto.DB.WriteAdapter
  # format_type of each column's resolved base type and typmod, with the
  # column collation's collisdeterministic (query_enforced_scalar v2
  # verified metadata). The relation resolves as the write will name it: by
  # its declared schema, else by the session's search_path. No relation by
  # that name verifies nothing. An enum reports base `enum`. A domain the walk
  # could not resolve is reported `base_verified`, so only identity-safe
  # decisions are made on it. The selecto_catalog_* column names tag the read
  # in driver traces.
  def column_catalog(connection, table) when is_binary(table),
    do: read_column_catalog(connection, quote_relation(table))

  defp read_column_catalog(connection, relation) do
    with {:ok, %{rows: rows}} <-
           execute_statement(connection, @column_catalog_sql, [relation], call_limit(connection)) do
      {:ok,
       Map.new(rows, fn [name, type, typtype, deterministic] ->
         info =
           case typtype do
             "e" -> %{type: "enum", deterministic: deterministic == true}
             "d" -> %{type: type, deterministic: deterministic == true, trust: :base_verified}
             _ -> %{type: type, deterministic: deterministic == true}
           end

         {name, info}
       end)}
    end
  end

  @impl Selecto.DB.WriteAdapter
  def write_capabilities(connection) do
    server_major =
      case server_version_major(connection) do
        {:ok, major} -> major
        _ -> nil
      end

    %{
      protocol_version: Capabilities.protocol_version(),
      insert: true,
      update: true,
      upsert: true,
      delete: true,
      write_graph: true,
      reference_only_root: true,
      prepared_candidate_state: true,
      graph_domain_inference: true,
      native_rule_candidates: true,
      mutation_expressions: true,
      reference_conditions: Selecto.Write.ReferenceConditions.kinds(),
      stored_tenants: true,
      native_constraint_mapping: true,
      returning: true,
      generated_keys: :returning,
      atomic_batch: true,
      transactions: true,
      committed_effect_sink: true,
      dialect: :postgresql,
      server_major: server_major,
      merge: is_integer(server_major) and server_major >= 15,
      merge_returning: is_integer(server_major) and server_major >= 17,
      merge_delete_missing: is_integer(server_major) and server_major >= 17
    }
  end

  @impl Selecto.DB.WriteAdapter
  def with_db_context_preview(connection, opts, fun) do
    with {:ok, opts} <- raw_context_options(opts),
         do: do_context_preview(connection, opts, fun)
  end

  defp do_context_preview(connection, opts, fun) do
    case connection do
      {:pool, pool_ref} ->
        if own_pool_reference?(pool_ref) do
          with {:ok, pool} <- resolve_live_pool_pid(pool_ref),
               do: with_db_context_preview(pool, opts, fun)
        else
          {:error, Selecto.DBContext.error(:db_context_refused)}
        end

      repo when is_atom(repo) and not is_nil(repo) ->
        if ecto_repo?(repo) do
          repo.checkout(fn ->
            context_preview(
              repo,
              opts,
              fun,
              not ecto_in_transaction?(repo),
              &execute_ecto_guard(repo, &1, &2, []),
              ecto_connection(repo)
            )
          end)
        else
          postgrex_context_preview(connection, opts, fun)
        end

      _ ->
        postgrex_context_preview(connection, opts, fun)
    end
  end

  defp postgrex_context_preview(connection, opts, fun) do
    DBConnection.run(
      connection,
      fn conn ->
        context_preview(
          conn,
          opts,
          fun,
          DBConnection.status(conn) == :idle,
          &guard_statement(conn, &1, &2),
          conn
        )
      end,
      client_cut(opts)
    )
  end

  defp context_preview(connection, opts, fun, false, execute, identity) do
    with :ok <-
           SelectoDBPostgreSQL.DBContext.admit(
             execute,
             opts[:selecto_db_context],
             false,
             identity
           ),
         do: fun.(connection)
  end

  defp context_preview(connection, opts, fun, true, _execute, _identity) do
    marker = make_ref()
    # transaction/3 admits context before invoking work. Roll back even a
    # successful preview; catalog/prepared-state projections never commit.
    case transaction(connection, fn conn -> rollback(conn, {marker, fun.(conn)}) end, opts) do
      {:error, {^marker, result}} -> result
      {:error, _} = error -> error
    end
  end

  @impl Selecto.DB.WriteAdapter
  def preview_write(connection, command, opts \\ [])

  def preview_write(%Selecto.Runtime.Context{connection: connection} = runtime, command, opts) do
    with {:ok, opts} <- Selecto.DBContext.prepare(%{runtime: runtime}, opts),
         do: preview_write(connection, command, opts)
  end

  def preview_write(connection, command, opts) do
    with {:ok, opts} <- raw_context_options(opts) do
      if opts[:selecto_db_context],
        do: with_db_context_preview(connection, opts, &raw_preview_write(&1, command, opts)),
        else: raw_preview_write(connection, command, opts)
    end
  end

  defp raw_preview_write(connection, %Graph{} = graph, opts) do
    with :ok <- validate_write_graph(graph) do
      server_major = graph_server_major(connection, opts)
      GraphCompiler.preview(graph, server_major, with_session_zone(opts, connection))
    end
  end

  defp raw_preview_write(connection, %Batch{} = batch, opts) do
    with :ok <- validate_write_batch(batch) do
      WriteCompiler.preview(batch, with_session_zone(opts, connection))
    end
  end

  defp raw_preview_write(connection, %Command{} = command, opts) do
    with :ok <- validate_write_command(command) do
      WriteCompiler.preview(command, with_session_zone(opts, connection))
    end
  end

  defp raw_preview_write(_connection, command, _opts), do: invalid_write_input(command)

  @doc """
  Executes a governed write.

  `opts[:authorization]` must be the `Selecto.Write.Authorization` that the
  governed entry point (`SelectoUpdato`) issued for exactly this command,
  batch, or graph. Without it the write fails with `:ungoverned_write` before
  any statement runs.
  """
  @impl Selecto.DB.WriteAdapter
  def execute_write(connection, write, opts \\ []) do
    with :ok <- Authorization.require_for(write, opts) do
      execute_write_unsafe(connection, write, opts)
    end
  end

  @doc """
  Executes a write without domain governance.

  For trusted tooling and adapter tests only; application code writes through
  `SelectoUpdato`.
  """
  @impl Selecto.DB.WriteAdapter
  def execute_write_unsafe(connection, command, opts \\ [])

  def execute_write_unsafe(
        %Selecto.Runtime.Context{connection: connection} = runtime,
        command,
        opts
      ) do
    with {:ok, opts} <- Selecto.DBContext.prepare(%{runtime: runtime}, opts),
         do: execute_write_unsafe(connection, command, opts)
  end

  def execute_write_unsafe(connection, command, opts) do
    with {:ok, opts} <- raw_context_options(opts),
         do: raw_execute_write_unsafe(connection, command, opts)
  end

  defp raw_execute_write_unsafe(connection, %Command{} = command, opts) do
    with :ok <- validate_write_command(command) do
      retry_opts = Keyword.put(opts, :selecto_retry_stale_write, true)

      with_write_transaction(connection, retry_opts, fn transactional_connection, opts ->
        execute_command_with_effects(transactional_connection, command, opts)
      end)
    end
  end

  defp raw_execute_write_unsafe(connection, %Batch{} = batch, opts) do
    with :ok <- validate_write_batch(batch) do
      retry_opts = Keyword.put(opts, :selecto_retry_stale_write, true)

      with_write_transaction(connection, retry_opts, fn transactional_connection, opts ->
        execute_batch_with_effects(transactional_connection, batch, opts)
      end)
    end
  end

  defp raw_execute_write_unsafe(connection, %Graph{} = graph, opts) do
    with :ok <- validate_write_graph(graph) do
      server_major = graph_server_major(connection, opts)
      retry_opts = Keyword.put(opts, :selecto_retry_stale_write, true)

      with_write_transaction(connection, retry_opts, fn transactional_connection, opts ->
        execute_graph_with_effects(transactional_connection, graph, server_major, opts)
      end)
    end
  end

  defp raw_execute_write_unsafe(_connection, command, _opts), do: invalid_write_input(command)

  defp execute_command_with_effects(connection, command, opts) do
    with {:ok, result} <- execute_write_command(connection, command, opts),
         :ok <- invoke_committed_effect_sink(connection, result, command, opts) do
      {:ok, result}
    end
  end

  defp execute_batch_with_effects(transactional_connection, batch, opts) do
    batch.commands
    |> Enum.reduce_while({:ok, []}, fn command, {:ok, results} ->
      case execute_write_command(transactional_connection, command, opts) do
        {:ok, result} -> {:cont, {:ok, [result | results]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, results} ->
        results = Enum.reverse(results)

        with :ok <-
               invoke_committed_effect_sink(
                 transactional_connection,
                 results,
                 batch,
                 opts
               ) do
          {:ok, results}
        end

      {:error, error} ->
        {:error, error}
    end
  end

  defp execute_graph_with_effects(connection, graph, server_major, opts) do
    with {:ok, result} <- execute_graph(connection, graph, server_major, opts),
         :ok <- invoke_committed_effect_sink(connection, result, graph, opts) do
      {:ok, result}
    end
  end

  @doc """
  Executes a governed prepared write.

  The preparation must return `{:ok, write, context, authorization}` with the
  governed entry point's authorization for exactly that write; otherwise the
  write fails with `:ungoverned_write` and the transaction rolls back.
  """
  @impl Selecto.DB.WriteAdapter
  def execute_prepared_write(connection, prepare_fun, opts \\ [])

  def execute_prepared_write(connection, prepare_fun, opts) when is_function(prepare_fun, 1) do
    execute_prepared_write_unsafe(
      connection,
      Authorization.governed_preparation(prepare_fun),
      opts
    )
  end

  def execute_prepared_write(_connection, prepare_fun, _opts),
    do: invalid_preparation(prepare_fun)

  @doc """
  Executes a prepared write without domain governance. The preparation returns
  `{:ok, write, context}`.

  For trusted tooling and adapter tests only; application code writes through
  `SelectoUpdato`.
  """
  @impl Selecto.DB.WriteAdapter
  def execute_prepared_write_unsafe(connection, prepare_fun, opts \\ [])

  def execute_prepared_write_unsafe(
        %Selecto.Runtime.Context{connection: connection} = runtime,
        prepare_fun,
        opts
      ) do
    with {:ok, opts} <- Selecto.DBContext.prepare(%{runtime: runtime}, opts),
         do: execute_prepared_write_unsafe(connection, prepare_fun, opts)
  end

  def execute_prepared_write_unsafe(connection, prepare_fun, opts) do
    with {:ok, opts} <- raw_context_options(opts),
         do: raw_execute_prepared_write_unsafe(connection, prepare_fun, opts)
  end

  defp raw_execute_prepared_write_unsafe(connection, prepare_fun, opts)
       when is_function(prepare_fun, 1) do
    with_write_transaction(connection, opts, fn transactional_connection, opts ->
      protected_state_loader =
        &load_prepared_state(transactional_connection, &1, opts)

      with {:ok, write, context} <- invoke_prepare(prepare_fun, protected_state_loader),
           :ok <- validate_prepared_write(write),
           :ok <- Capabilities.require(write_capabilities(transactional_connection), write),
           write_opts = Keyword.put(opts, :context, context),
           :ok <- lock_prepared_membership_parent(transactional_connection, write, write_opts),
           {:ok, result} <- execute_prepared(transactional_connection, write, write_opts),
           :ok <-
             invoke_committed_effect_sink(transactional_connection, result, write, write_opts) do
        {:ok, result}
      end
    end)
  end

  defp raw_execute_prepared_write_unsafe(_connection, prepare_fun, _opts),
    do: invalid_preparation(prepare_fun)

  defp invalid_preparation(prepare_fun) do
    {:error,
     Error.new(:invalid_preparation, "prepared write requires a one-argument function",
       details: %{actual: prepare_fun}
     )}
  end

  @doc false
  @spec load_candidate_state(term(), CandidateRequest.t(), keyword()) ::
          {:ok, CandidateState.t()} | {:error, Error.t()}
  def load_candidate_state(connection, request, opts \\ [])

  def load_candidate_state(connection, %CandidateRequest{} = request, opts) do
    with :ok <- validate_candidate_request(request),
         :ok <- require_current_rows(connection, opts),
         {:ok, predicate} <-
           WriteCompiler.compile_predicate(
             request.parent_command.predicate,
             candidate_opts(request.parent_command, request.context, connection)
           ),
         parent_query =
           "SELECT #{quote_identifier(request.parent_key)} FROM " <>
             "#{quote_relation(request.parent_command.relation)} WHERE #{predicate.text} FOR UPDATE",
         {:ok, parent_result} <-
           execute_candidate_query(connection, parent_query, predicate.params, opts),
         {:ok, parent_id} <- exactly_one_parent(parent_result, request),
         {:ok, taken} <- candidate_association(request, connection),
         child_query = candidate_child_query(request, candidate_fields(request), taken.text),
         {:ok, child_result} <-
           execute_candidate_query(connection, child_query, [parent_id | taken.params], opts),
         :ok <- ensure_candidate_bound(child_result, request) do
      {:ok,
       %CandidateState{
         rows: result_rows(child_result),
         complete?: true,
         protection: :locked,
         revision: %{
           parent_key: request.parent_key,
           parent_id: parent_id,
           association: request.association
         }
       }}
    end
  end

  def load_candidate_state(_connection, request, _opts) do
    {:error,
     Error.new(:invalid_candidate_request, "expected a portable candidate-state request",
       details: %{actual: request}
     )}
  end

  @doc false
  @spec load_record_state(term(), RecordRequest.t(), keyword()) ::
          {:ok, RecordState.t()} | {:error, Error.t()}
  def load_record_state(connection, request, opts \\ [])

  def load_record_state(connection, %RecordRequest{} = request, opts) do
    with :ok <- validate_record_request(request),
         :ok <- require_current_upsert_target(connection, request, opts),
         {:ok, predicate} <-
           WriteCompiler.compile_predicate(
             request.predicate,
             candidate_opts(request, request.context, connection)
           ),
         fields = request.fields |> Enum.map(&to_string/1) |> Enum.uniq() |> Enum.sort(),
         selected = Enum.map_join(fields, ", ", &quote_identifier/1),
         {:ok, owner} <- record_owner(connection, request, length(predicate.params), opts),
         query =
           "SELECT #{selected} FROM #{quote_relation(request.relation)} " <>
             "WHERE (#{predicate.text})#{owner.text}" <> record_lock(request),
         load = fn ->
           execute_candidate_query(connection, query, predicate.params ++ owner.params, opts)
         end,
         {:ok, result} <- load_upsert_target(connection, request, load, opts),
         {:ok, values, exists?} <- record_state_values(result, request) do
      {:ok, %RecordState{values: values, complete?: true, protection: :locked, exists?: exists?}}
    end
  end

  def load_record_state(_connection, request, _opts) do
    {:error,
     Error.new(:invalid_record_request, "expected a portable record-state request",
       details: %{actual: request}
     )}
  end

  # A preview only looks at the row, also where it may not write.
  defp record_lock(%{lock: false}), do: ""
  defp record_lock(_request), do: " FOR UPDATE"

  # A nested child is looked up under the parent that its graph names. By its own
  # key alone, the child of a parent outside the write's limits would be locked,
  # and a rule's refusal would tell what it stores.
  defp record_owner(_connection, %RecordRequest{ownership: nil}, _offset, _opts),
    do: {:ok, %{text: "", params: []}}

  defp record_owner(
         connection,
         %RecordRequest{
           ownership: %{
             parent_command: %Command{operation: operation} = parent,
             parent_key: parent_key,
             child_key: child_key
           }
         } = request,
         offset,
         opts
       )
       when operation in [:update, :delete] do
    with true <- candidate_identifier?(parent_key) and candidate_identifier?(child_key),
         {:ok, predicate} <-
           WriteCompiler.compile_predicate(
             parent.predicate,
             candidate_opts(parent, request.context, connection)
           ),
         query =
           "SELECT #{quote_identifier(parent_key)} FROM #{quote_relation(parent.relation)} " <>
             "WHERE #{predicate.text} FOR UPDATE",
         {:ok, result} <- execute_candidate_query(connection, query, predicate.params, opts),
         {:ok, parent_id} <- exactly_one_owner(result) do
      {:ok, %{text: " AND #{quote_identifier(child_key)} = $#{offset + 1}", params: [parent_id]}}
    else
      false -> unavailable_owner()
      {:error, _reason} = error -> error
    end
  end

  defp record_owner(_connection, %RecordRequest{}, _offset, _opts), do: unavailable_owner()

  defp exactly_one_owner(%{rows: [[parent_id]]}), do: {:ok, parent_id}

  defp exactly_one_owner(%{rows: rows}) do
    {:error,
     Error.new(:cardinality_mismatch, "candidate parent matched an unexpected number of rows",
       details: %{expected: 1, actual: length(rows)}
     )}
  end

  defp unavailable_owner do
    {:error,
     Error.new(:validation, "owned candidate anchor is unavailable",
       details: %{code: :required_data_rule_pending}
     )}
  end

  defp load_prepared_state(connection, {:write_graph_domain, domain}, opts),
    do: SelectoDBPostgreSQL.GraphDomainInference.infer(connection, domain, opts)

  defp load_prepared_state(connection, %Selecto.Write.RuleCandidateRequest{} = request, opts),
    do: SelectoDBPostgreSQL.RuleCandidate.project(connection, request, opts)

  defp load_prepared_state(connection, %CandidateRequest{} = request, opts),
    do: load_candidate_state(connection, request, opts)

  defp load_prepared_state(connection, %RecordRequest{} = request, opts),
    do: load_record_state(connection, request, opts)

  defp load_prepared_state(_connection, request, _opts) do
    {:error,
     Error.new(:invalid_preparation, "prepared state loader received an unsupported request",
       details: %{actual: request}
     )}
  end

  defp validate_write_batch(%Batch{} = batch), do: Batch.validate(batch)
  defp validate_write_graph(%Graph{} = graph), do: Graph.validate(graph)
  defp validate_write_command(%Command{} = command), do: Command.validate(command)

  defp validate_prepared_write(%Command{} = command), do: validate_write_command(command)
  defp validate_prepared_write(%Batch{} = batch), do: validate_write_batch(batch)
  defp validate_prepared_write(%Graph{} = graph), do: validate_write_graph(graph)

  defp validate_prepared_write(other),
    do: invalid_write_input(other) |> elem(1) |> then(&{:error, &1})

  defp execute_prepared(connection, %Command{} = command, opts),
    do: execute_write_command(connection, command, opts)

  defp execute_prepared(connection, %Batch{} = batch, opts) do
    batch.commands
    |> Enum.reduce_while({:ok, []}, fn command, {:ok, results} ->
      case execute_write_command(connection, command, opts) do
        {:ok, result} -> {:cont, {:ok, [result | results]}}
        {:error, %Error{} = error} -> {:halt, {:error, error}}
      end
    end)
    |> case do
      {:ok, results} -> {:ok, Enum.reverse(results)}
      error -> error
    end
  end

  defp execute_prepared(connection, %Graph{} = graph, opts),
    do: execute_graph(connection, graph, graph_server_major(connection, opts), opts)

  # Candidate rules acquire this lock while loading the protected collection.
  # Nested membership writers without a candidate rule still need the same
  # boundary, so Updato marks the root lock obligation on its governed graph.
  # Direct raw graphs are deliberately outside this claim and have no marker.
  defp lock_prepared_membership_parent(connection, %Graph{} = graph, opts) do
    case Map.get(graph.metadata, :membership_parent_lock) do
      nil -> :ok
      %{parent_key: parent_key} -> lock_graph_root_parent(connection, graph, parent_key, opts)
      _other -> invalid_membership_parent_lock(graph)
    end
  end

  defp lock_prepared_membership_parent(_connection, _write, _opts), do: :ok

  defp lock_graph_root_parent(
         connection,
         %Graph{root: {node_id, row_id}} = graph,
         parent_key,
         opts
       ) do
    with true <- candidate_identifier?(parent_key),
         {:ok, root_command} <- graph_root_command(graph, node_id, row_id),
         true <- root_command.operation in [:update, :delete],
         false <- is_nil(root_command.predicate),
         {:ok, predicate} <-
           WriteCompiler.compile_predicate(
             root_command.predicate,
             candidate_opts(root_command, Keyword.get(opts, :context, %{}), connection)
           ),
         query =
           "SELECT #{quote_identifier(parent_key)} FROM #{quote_relation(root_command.relation)} " <>
             "WHERE #{predicate.text} FOR UPDATE",
         {:ok, result} <- execute_candidate_query(connection, query, predicate.params, opts),
         :ok <- exactly_one_locked_parent(result, root_command, parent_key) do
      :ok
    else
      false -> invalid_membership_parent_lock(graph)
      {:error, _reason} = error -> error
    end
  end

  defp lock_graph_root_parent(_connection, graph, _parent_key, _opts),
    do: invalid_membership_parent_lock(graph)

  defp graph_root_command(%Graph{nodes: nodes}, node_id, row_id) do
    with %Graph.Node{rows: rows} <- Enum.find(nodes, &(&1.id == node_id)),
         %Graph.Row{command: %Command{} = command} <- Enum.find(rows, &(&1.id == row_id)) do
      {:ok, command}
    else
      _ -> {:error, Error.new(:invalid_membership_parent_lock, "graph root is unavailable")}
    end
  end

  defp exactly_one_locked_parent(%{rows: [[_parent_id]]}, _command, _parent_key), do: :ok

  defp exactly_one_locked_parent(result, command, parent_key) do
    {:error,
     Error.new(:cardinality_mismatch, "membership parent lock requires exactly one root row",
       details: %{
         relation: command.relation,
         parent_key: parent_key,
         actual: length(Map.get(result, :rows, []))
       }
     )}
  end

  defp invalid_membership_parent_lock(graph) do
    {:error,
     Error.new(
       :invalid_membership_parent_lock,
       "governed nested graph has an invalid parent lock obligation",
       details: %{root: graph.root}
     )}
  end

  defp invoke_prepare(prepare_fun, candidate_loader) do
    case prepare_fun.(candidate_loader) do
      {:ok, write, context} when is_map(context) ->
        {:ok, write, context}

      {:error, %Error{} = error} ->
        {:error, error}

      {:error, %{type: type, message: message, details: details}}
      when is_atom(type) and is_binary(message) and is_map(details) ->
        {:error, Error.new(type, message, details: details)}

      {:error, _reason} = error ->
        error

      other ->
        {:error,
         Error.new(:invalid_preparation, "prepared write returned an invalid result",
           details: %{actual: other}
         )}
    end
  rescue
    exception ->
      {:error,
       Error.adapter_failure(
         :candidate_preparation_failed,
         :postgresql,
         exception.__struct__,
         "PostgreSQL candidate preparation failed"
       )}
  catch
    kind, _reason ->
      {:error,
       Error.adapter_failure(
         :candidate_preparation_failed,
         :postgresql,
         kind,
         "PostgreSQL candidate preparation failed"
       )}
  end

  defp validate_candidate_request(%CandidateRequest{} = request) do
    identifiers =
      [
        request.parent_command.relation,
        request.parent_key,
        request.child_relation,
        request.child_key
      ] ++ request.identity_fields ++ request.fields

    cond do
      request.parent_command.operation not in [:update, :delete] ->
        {:error,
         Error.new(:invalid_candidate_request, "candidate parent must be an existing row",
           details: %{operation: request.parent_command.operation}
         )}

      is_nil(request.parent_command.predicate) ->
        {:error,
         Error.new(:invalid_candidate_request, "candidate parent requires a scoped predicate")}

      not is_integer(request.max_rows) or request.max_rows < 1 or request.max_rows > 1_000 ->
        {:error,
         Error.new(:invalid_candidate_request, "candidate row bound is invalid",
           details: %{max_rows: request.max_rows, maximum: 1_000}
         )}

      request.identity_fields == [] ->
        {:error, Error.new(:invalid_candidate_request, "candidate identity fields are required")}

      not Enum.all?(identifiers, &candidate_identifier?/1) ->
        {:error, Error.new(:invalid_candidate_request, "candidate identifiers are invalid")}

      true ->
        :ok
    end
  end

  defp validate_record_request(%RecordRequest{} = request) do
    identifiers = [request.relation | request.fields]

    cond do
      request.operation not in [:update, "update", :upsert, "upsert"] ->
        {:error,
         Error.new(
           :invalid_record_request,
           "record state is only available for updates or upserts"
         )}

      is_nil(request.predicate) ->
        {:error, Error.new(:invalid_record_request, "record state requires a scoped predicate")}

      request.fields == [] or not Enum.all?(identifiers, &candidate_identifier?/1) ->
        {:error, Error.new(:invalid_record_request, "record-state identifiers are invalid")}

      true ->
        :ok
    end
  end

  defp candidate_identifier?(identifier) when is_atom(identifier), do: not is_nil(identifier)

  defp candidate_identifier?(identifier) when is_binary(identifier),
    do: String.trim(identifier) != ""

  defp candidate_identifier?(_identifier), do: false

  defp execute_candidate_query(connection, query, params, opts) do
    connection
    |> execute_statement(query, params, Keyword.take(opts, [:timeout, :log]))
    |> case do
      {:ok, result} -> {:ok, result}
      # A typed refusal stays what it is.
      {:error, %Error{} = error} -> {:error, error}
      {:error, reason} -> {:error, write_error(:candidate_state_load_failed, reason)}
    end
  end

  defp exactly_one_parent(%{rows: [[parent_id]]}, _request), do: {:ok, parent_id}

  defp exactly_one_parent(%{rows: rows}, request) do
    {:error,
     Error.new(:cardinality_mismatch, "candidate parent matched an unexpected number of rows",
       details: %{relationship: request.relationship, expected: 1, actual: length(rows)}
     )}
  end

  defp exactly_one_record(%{rows: [_row], columns: _columns} = result, _request),
    do: {:ok, result_rows(result) |> hd()}

  defp exactly_one_record(%{rows: rows}, _request) do
    {:error,
     Error.new(:cardinality_mismatch, "record candidate matched an unexpected number of rows",
       details: %{expected: 1, actual: length(rows)}
     )}
  end

  defp record_state_values(result, %RecordRequest{operation: operation})
       when operation in [:upsert, "upsert"] do
    case Map.get(result, :rows, []) do
      [] -> {:ok, %{}, false}
      [_row] -> with {:ok, values} <- exactly_one_record(result, nil), do: {:ok, values, true}
      _rows -> exactly_one_record(result, nil) |> then(fn {:error, error} -> {:error, error} end)
    end
  end

  defp record_state_values(result, request) do
    with {:ok, values} <- exactly_one_record(result, request), do: {:ok, values, true}
  end

  # A lock on a parent does not renew the snapshot of a REPEATABLE READ transaction,
  # so the rows read after it may lack those that the last holder has committed.
  defp require_current_rows(connection, opts) do
    case execute_candidate_query(
           connection,
           "SELECT pg_catalog.current_setting('transaction_isolation')",
           [],
           opts
         ) do
      {:ok, %{rows: [[isolation]]}} when isolation in ["read committed", "serializable"] ->
        :ok

      {:ok, _result} ->
        {:error,
         Error.new(
           :validation,
           "a REPEATABLE READ transaction cannot check the current rows of a collection",
           details: %{code: :required_data_rule_pending}
         )}

      {:error, _reason} = error ->
        error
    end
  end

  defp require_current_upsert_target(connection, %RecordRequest{operation: operation}, opts)
       when operation in [:upsert, "upsert"],
       do: require_current_rows(connection, opts)

  defp require_current_upsert_target(_connection, _request, _opts), do: :ok

  # An absent conflict target has no row to lock. The lock on its table waits for the
  # writes that have begun and holds off others until the transaction ends, and the
  # target is read once more under it.
  defp load_upsert_target(connection, %RecordRequest{operation: operation} = request, load, opts)
       when operation in [:upsert, "upsert"] do
    lock = "LOCK TABLE #{quote_relation(request.relation)} IN SHARE ROW EXCLUSIVE MODE"

    with {:ok, %{rows: []}} <- load.(),
         {:ok, _locked} <- execute_candidate_query(connection, lock, [], opts),
         do: load.()
  end

  defp load_upsert_target(_connection, _request, load, _opts), do: load.()

  defp candidate_fields(request) do
    (request.fields ++ request.identity_fields)
    |> Enum.map(&to_string/1)
    |> Enum.uniq()
    |> Enum.sort()
  end

  # A text for a uuid column is bound as in the write itself: by the type of the parameter
  # on a connection of the driver, else by the declared type.
  defp candidate_opts(command, context, connection) do
    uuids =
      for {field, type} <- Map.get(command.metadata, :field_types, %{}),
          to_string(type) == "uuid",
          do: to_string(field)

    command
    |> WriteCompiler.predicate_opts(with_session_zone([context: context], connection))
    |> Keyword.put(:uuid_columns, uuids)
    |> Keyword.put(:describe_write_parameters, is_struct(connection, DBConnection))
  end

  defp candidate_association(%{association: nil}, _connection),
    do: {:ok, %{text: "TRUE", params: []}}

  defp candidate_association(request, connection) do
    opts = with_session_zone([context: request.context], connection)
    WriteCompiler.compile_predicate({:associated, request.association}, opts, 1)
  end

  defp candidate_child_query(request, fields, taken) do
    selected = Enum.map_join(fields, ", ", &quote_identifier/1)
    order = Enum.map_join(request.identity_fields, ", ", &quote_identifier/1)

    "SELECT #{selected} FROM #{quote_relation(request.child_relation)} " <>
      "WHERE #{quote_identifier(request.child_key)} = $1 " <>
      if(request.association, do: "AND #{taken} ", else: "") <>
      "ORDER BY #{order} " <>
      "LIMIT #{request.max_rows + 1}"
  end

  defp ensure_candidate_bound(%{rows: rows}, request) when length(rows) <= request.max_rows,
    do: :ok

  defp ensure_candidate_bound(%{rows: rows}, request) do
    {:error,
     Error.new(:candidate_state_limit_exceeded, "candidate state exceeds its row bound",
       details: %{
         relationship: request.relationship,
         max_rows: request.max_rows,
         observed_at_least: length(rows)
       }
     )}
  end

  defp quote_relation(relation) do
    relation
    |> to_string()
    |> String.split(".")
    |> Enum.map_join(".", &quote_identifier/1)
  end

  defp invalid_write_input(command) do
    {:error,
     Error.new(:invalid_command, "expected a portable write command, batch, or graph",
       details: %{actual: command}
     )}
  end

  defp invoke_committed_effect_sink(connection, result, write, opts) do
    CommittedEffectSink.invoke(
      Keyword.get(opts, :committed_effect_sink),
      connection,
      result,
      %{adapter: :postgresql, write: write}
    )
  end

  defp execute_graph(connection, %Graph{} = graph, server_major, opts) do
    with :ok <- SelectoDBPostgreSQL.GraphDomainInference.validate(connection, graph, opts) do
      do_execute_graph(connection, graph, server_major, opts)
    end
  end

  defp do_execute_graph(connection, %Graph{} = graph, server_major, opts) do
    graph.nodes
    |> Enum.reduce_while({:ok, %{}, 0, []}, fn node, {:ok, results, affected_rows, strategies} ->
      with {:ok, materialized} <- Materializer.materialize_node(node, results),
           {:ok, node_results, node_affected, strategy} <-
             execute_graph_node(connection, materialized, server_major, opts) do
        results =
          Map.merge(
            results,
            graph_node_results(node.id, node_results)
          )

        {:cont,
         {:ok, results, affected_rows + node_affected, strategies ++ [{node.id, strategy}]}}
      else
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, results, affected_rows, strategies} ->
        {:ok,
         %Result{
           operation: :graph,
           affected_rows: affected_rows,
           rows: Materializer.root_rows(graph, results),
           metadata:
             %{
               dialect: :postgresql,
               atomic?: true,
               server_major: server_major,
               node_strategies: Map.new(strategies)
             }
             |> Map.merge(Materializer.outcome_metadata(graph, results))
         }}

      error ->
        error
    end
  end

  defp graph_node_results(node_id, results),
    do: Map.new(results, fn {row_id, result} -> {{node_id, row_id}, result} end)

  defp execute_graph_node(connection, node, server_major, opts) do
    with {:ok, opts} <- graph_identity_options(connection, node, opts) do
      if GraphCompiler.merge_eligible?(node, server_major) do
        node
        |> GraphCompiler.merge_parts()
        |> Enum.reduce_while({:ok, %{}, 0, :merge}, fn part, {:ok, results, affected, :merge} ->
          case execute_merge_part(connection, part, opts) do
            {:ok, added, count} ->
              {:cont, {:ok, Map.merge(results, added), affected + count, :merge}}

            {:error, _} = error ->
              {:halt, error}
          end
        end)
      else
        execute_graph_node_fallback(connection, node, GraphCompiler.fallback_options(node, opts))
      end
    end
  end

  # Only stored rows to delete: none of the submitted ones is left for a MERGE.
  defp execute_merge_part(connection, %{rows: []} = node, opts) do
    opts = GraphCompiler.fallback_options(node, opts)

    with {:ok, results, affected_rows, _strategy} <-
           execute_graph_node_fallback(connection, node, opts),
         do: {:ok, results, affected_rows}
  end

  defp execute_merge_part(connection, node, opts) do
    with {:ok, statement} <- GraphCompiler.compile_merge(node, opts),
         {:ok, lock} <- GraphCompiler.compile_lock(node, opts),
         :ok <- lock_rows(connection, lock, opts),
         {:ok, query_result} <-
           execute_statement(connection, statement.text, statement.params, opts),
         {:ok, {results, affected_rows}} <- GraphCompiler.merge_results(node, query_result) do
      {:ok, results, affected_rows}
    else
      {:error, %WriteParameter.StaleStatement{} = stale} ->
        if Keyword.get(opts, :selecto_retry_stale_write, false),
          do: {:error, stale},
          else: {:error, write_error(:execution_failed, stale.error)}

      {:error, %Error{} = error} ->
        {:error, error}

      {:error, reason} ->
        {:error, write_error(:execution_failed, reason)}
    end
  end

  # Unlike ordinary DBConnection writes, sync identity comparisons need catalog
  # facts: ParameterDescription gives the inferred parameter type, not whether a
  # column has string/enum equality. Read once per node, on either execution path,
  # and reuse the result for every fallback row and its cleanup. Numeric/temporal
  # identities need only their portable types and incur no catalog query.
  defp graph_identity_options(connection, %{strategy: :sync, rows: [row | _]} = node, opts) do
    if GraphCompiler.needs_identity_catalog?(node) do
      with {:ok, facts} <- write_facts(connection, row.command, opts) do
        if Enum.all?(node.identity_fields, &Map.has_key?(facts.column_types, to_string(&1))) do
          # PostgreSQL's name is category S too, but its cast truncates. Its
          # native name = text operator compares the complete source instead.
          # uuid is category U, but text-to-uuid is lossless, so a string
          # identity keeps native uuid equality rather than refusing.
          types =
            for {field, %{sql: type, category: category, name?: false}} <- facts.column_types,
                category in ["S", "E"] or type == "uuid",
                into: %{},
                do: {field, type}

          {:ok, Keyword.put(opts, :merge_identity_types, types)}
        else
          {:error,
           Error.new(:invalid_graph, "sync identity columns are missing from the relation")}
        end
      end
    else
      {:ok, Keyword.put(opts, :merge_identity_types, %{})}
    end
  end

  defp graph_identity_options(_connection, _node, opts), do: {:ok, opts}

  defp execute_graph_node_fallback(connection, node, opts) do
    with {:ok, row_results, affected_rows} <- execute_graph_rows(connection, node.rows, opts),
         {:ok, cleanup} <- Materializer.delete_missing_command(node, row_results),
         {:ok, cleanup_affected} <- execute_graph_cleanup(connection, cleanup, opts) do
      {:ok, row_results, affected_rows + cleanup_affected, :ordered_fallback}
    end
  end

  defp execute_graph_rows(connection, rows, opts) do
    Enum.reduce_while(rows, {:ok, %{}, 0}, fn row, {:ok, results, affected_rows} ->
      case execute_write_command(connection, row.command, opts) do
        {:ok, result} ->
          {:cont, {:ok, Map.put(results, row.id, result), affected_rows + result.affected_rows}}

        {:error, _} = error ->
          {:halt, error}
      end
    end)
  end

  defp execute_graph_cleanup(_connection, nil, _opts), do: {:ok, 0}

  defp execute_graph_cleanup(connection, command, opts) do
    # Cleanup compares the identities the rows just returned from the column
    # itself, so they cannot narrow. Casting them to the declared portable type
    # would refuse a stored value of a different type (numeric vs :integer).
    case execute_write_command(
           connection,
           command,
           Keyword.delete(opts, :identity_parameter_casts)
         ) do
      {:ok, result} -> {:ok, result.affected_rows}
      {:error, _} = error -> error
    end
  end

  defp graph_server_major(connection, opts) do
    case Keyword.fetch(opts, :server_version_major) do
      {:ok, major} when is_integer(major) and major > 0 ->
        major

      _ ->
        case server_version_major(connection) do
          {:ok, major} -> major
          _ -> 0
        end
    end
  end

  @shared_key_lock "SELECT CAST(pg_catalog.pg_advisory_xact_lock(" <>
                     "pg_catalog.hashtextextended($1, 0)) AS pg_catalog.text), " <>
                     "pg_catalog.current_setting('transaction_isolation')"

  defp execute_write_command(connection, %Command{} = command, opts) do
    key = ReferenceGuards.generated_key(command)

    with :ok <- lock_shared_keys(connection, command, opts) do
      if key,
        do: execute_keyed_command(connection, command, key, opts),
        else: execute_command(connection, command, opts)
    end
  end

  # A key that the database makes is held to its guards once the row is written.
  defp execute_keyed_command(connection, command, key, opts) do
    with {:ok, result} <-
           execute_command(connection, ReferenceGuards.returning_key(command, key), opts),
         :ok <-
           ReferenceGuards.check_keys(command, key, result.rows, &check_key(connection, &1, opts)) do
      {:ok, %{result | rows: ReferenceGuards.returned_rows(result.rows, command, key)}}
    end
  end

  defp check_key(connection, command, opts) do
    with :ok <- lock_shared_keys(connection, command, opts),
         {:ok, opts} <- write_options(connection, command, opts),
         do: answer(connection, WriteCompiler.compile_key_check(command, opts), opts)
  end

  defp answer(connection, statement, opts) do
    with {:ok, statement} <- statement,
         {:ok, %{rows: [[answer]]}} <-
           execute_statement(connection, statement.text, statement.params, opts) do
      {:ok, answer == true}
    else
      {:error, %Error{}} = error ->
        error

      {:error, %WriteParameter.StaleStatement{} = stale} = error ->
        if Keyword.get(opts, :selecto_retry_stale_write, false),
          do: error,
          else: {:error, write_error(:execution_failed, stale.error)}

      {:error, reason} ->
        {:error, write_error(:execution_failed, reason)}
    end
  end

  # A row of the same key in the other table is no conflict to PostgreSQL, so two
  # transactions would each pass the check that the other one's row fails. The lock is
  # taken in a statement of its own: under READ COMMITTED, the one that checks then
  # sees what its holder has committed. In a host's REPEATABLE READ transaction it would
  # not, so the write is refused.
  defp lock_shared_keys(connection, command, opts) do
    command
    |> ReferenceGuards.lock_names(opts)
    |> Enum.reduce_while(:ok, fn name, :ok ->
      case execute_statement(connection, @shared_key_lock, ["selecto shared key " <> name], opts) do
        {:ok, %{rows: [[_lock, isolation]]}} when isolation != "repeatable read" ->
          {:cont, :ok}

        {:ok, _result} ->
          {:halt,
           {:error,
            Error.new(
              :query_enforcement,
              "a REPEATABLE READ transaction cannot check a key that another table shares",
              details: %{code: :query_rule_not_evaluable}
            )}}

        {:error, reason} ->
          {:halt, {:error, write_error(:execution_failed, reason)}}
      end
    end)
  end

  defp execute_command(connection, %Command{} = command, opts) do
    declared = command.relation

    with {:ok, opts} <- write_options(connection, command, opts),
         :ok <- verify_native_constraints(connection, command, declared, opts),
         {:ok, statement} <- WriteCompiler.compile(command, opts),
         {:ok, lock} <- WriteCompiler.compile_lock(command, opts),
         :ok <- lock_rows(connection, lock, opts),
         {:ok, query_result} <- execute_guarded_statement(connection, command, statement, opts),
         {:ok, affected_rows} <- enforce_cardinality(command, query_result),
         :ok <-
           ReferenceGuards.written(command, affected_rows, fn ->
             answer(connection, WriteCompiler.compile_match(command, opts), opts)
           end) do
      reference_only? = Map.get(command.metadata, :reference_only) == true

      {:ok,
       %Result{
         operation: command.operation,
         affected_rows: if(reference_only?, do: 0, else: affected_rows),
         rows: result_rows(query_result),
         metadata:
           if(reference_only?,
             do: %{dialect: :postgresql, reference_only: true},
             else: %{dialect: :postgresql}
           )
       }}
    else
      {:error, %WriteParameter.StaleStatement{} = stale} ->
        if Keyword.get(opts, :selecto_retry_stale_write, false),
          do: {:error, stale},
          else: {:error, write_error(:execution_failed, stale.error, command)}

      {:error, %Error{} = error} ->
        {:error, error}

      {:error, reason} ->
        {:error, write_error(:execution_failed, reason, command)}
    end
  end

  defp lock_rows(_connection, nil, _opts), do: :ok

  defp lock_rows(connection, lock, opts) do
    with {:ok, _result} <- execute_statement(connection, lock.text, lock.params, opts), do: :ok
  end

  # ParameterStatus is updated by Postgrex after SET, RESET, transaction
  # rollback and reconnect. Read it on the actual checked-out connection,
  # after BEGIN/savepoint has assigned a backend even behind a pooler.
  defp write_options(%DBConnection{} = connection, _command, opts) do
    case fast_postgrex_parameters(connection, opts) do
      %{"client_encoding" => encoding} when is_binary(encoding) ->
        # ParameterStatus can preserve an accepted alias such as UNICODE,
        # whereas pg_client_encoding() always returns its canonical name.
        if local_utf8(encoding) == :ok,
          do: {:ok, Keyword.put(opts, :describe_write_parameters, true)},
          else: invalid_write_encoding()

      _other ->
        invalid_write_encoding()
    end
  end

  # Custom module/Ecto execution retains its catalog path: those APIs do not
  # expose the transaction's checked-out Postgrex connection here.
  defp write_options(connection, command, opts) do
    with {:ok, facts} <- write_facts(connection, command, opts),
         do: {:ok, Keyword.put(opts, :uuid_columns, facts.uuid_columns)}
  end

  defp invalid_write_encoding do
    {:error,
     Error.new(
       :query_enforcement,
       "PostgreSQL the session's client_encoding is not UTF8: parameters would be misread",
       details: %{
         code: :query_rule_not_evaluable,
         reason: :client_encoding,
         adapter: :postgresql
       }
     )}
  end

  # One statement before a command: client_encoding (UTF8, as for a read), the
  # transaction's isolation level (a guarded write needs READ COMMITTED) and
  # the written relation's uuid columns
  # (a domain over uuid included), whose text values bind as the driver
  # encodes a uuid. Sync graphs also need the resolved base types and categories
  # for identity comparisons: portable :string alone loses citext equality.
  # Only string (S) and enum (E) categories admit a source string identity cast;
  # name retains text to avoid truncation. Resolve domains to their base types
  # and format with typmod -1: this preserves unmodified
  # bpchar/bit names instead of implying char(1)/bit(1). Comparisons apply no
  # column typmods or domain constraints. The relation resolves as the write names it.
  @write_facts_sql """
  WITH RECURSIVE walk (attname, typid, depth) AS (
    SELECT a.attname::pg_catalog.text, a.atttypid, 0
    FROM pg_catalog.pg_attribute a
    WHERE a.attrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1::pg_catalog.text)
      AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped
    UNION ALL
    SELECT w.attname, t.typbasetype, w.depth OPERATOR(pg_catalog.+) 1
    FROM walk w JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) w.typid
    WHERE t.typtype OPERATOR(pg_catalog.=) 'd' AND w.depth OPERATOR(pg_catalog.<) 16
  )
  SELECT CAST(pg_catalog.pg_client_encoding() AS pg_catalog.text) AS selecto_guard_encoding,
         pg_catalog.current_setting('transaction_isolation') AS selecto_guard_isolation,
         ARRAY(SELECT w.attname FROM walk w
               WHERE w.typid OPERATOR(pg_catalog.=) CAST('pg_catalog.uuid' AS pg_catalog.regtype))
           AS selecto_guard_uuid_columns,
         ARRAY(SELECT ARRAY[w.attname, pg_catalog.format_type(w.typid, -1),
                            CAST(t.typcategory AS pg_catalog.text),
                            CAST(w.typid OPERATOR(pg_catalog.=)
                                 CAST('pg_catalog.name' AS pg_catalog.regtype) AS pg_catalog.text)]
               FROM walk w JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) w.typid
               WHERE t.typtype OPERATOR(pg_catalog.<>) 'd') AS selecto_guard_column_types
  """

  defp write_facts(connection, %Command{relation: relation}, opts) do
    case execute_statement(
           connection,
           @write_facts_sql,
           [quote_relation(relation)],
           Keyword.take(opts, [:timeout, :log])
         ) do
      {:ok, %{rows: [["UTF8", isolation, uuid_columns, column_types]]}}
      when is_binary(isolation) ->
        {:ok,
         %{
           isolation: isolation,
           uuid_columns: List.wrap(uuid_columns),
           column_types:
             Map.new(column_types, fn [name, type, category, name_type] ->
               {name, %{sql: type, category: category, name?: name_type == "true"}}
             end)
         }}

      {:ok, %{rows: [[encoding, _isolation, _uuid_columns, _column_types]]}}
      when is_binary(encoding) ->
        {:error,
         Error.new(
           :query_enforcement,
           "PostgreSQL the session's client_encoding is not UTF8: parameters would be misread",
           details: %{
             code: :query_rule_not_evaluable,
             reason: :client_encoding,
             adapter: :postgresql
           }
         )}

      {:ok, _unreadable} ->
        {:error,
         Error.new(:query_enforcement, "PostgreSQL cannot read the written relation's facts",
           details: %{code: :query_rule_not_evaluable, adapter: :postgresql}
         )}

      {:error, reason} ->
        {:error, write_error(:execution_failed, reason)}
    end
  end

  # The statement itself returns the scope decision. No catalog guard or
  # physical-row read is needed for host-installed objects or concurrent DDL.
  defp execute_guarded_statement(connection, command, statement, opts) do
    case PostImage.prepare(command) do
      {:plain, _command} ->
        execute_checked_statement(connection, command, statement, opts)

      {:post_image, command} ->
        predicate_opts = WriteCompiler.predicate_opts(command, opts)

        with {:ok, checked} <-
               PostImage.returning(
                 statement,
                 command,
                 &WriteCompiler.compile_predicate(&1, predicate_opts, &2),
                 opts
               ),
             {:ok, result} <- execute_checked_statement(connection, command, checked, opts) do
          PostImage.verify(result)
        end
    end
  end

  # The same RETURNING says whether a row meets the conditions of its reference.
  defp execute_checked_statement(connection, command, statement, opts) do
    ReferenceConditions.run(
      statement,
      command,
      __MODULE__,
      &WriteCompiler.guard_tenant/3,
      &execute_statement(connection, &1.text, &1.params, opts)
    )
  end

  defp with_write_transaction(connection, opts, fun) do
    with_postgres_transaction(connection, opts, fn transactional_connection, opts ->
      fun.(transactional_connection, with_session_zone(opts, transactional_connection))
    end)
  end

  # The compiler asks only for a filter whose reading has no zone. A preview may
  # have no connection; its statement then casts in the session that runs it.
  defp with_session_zone(opts, connection) when connection in [nil, :compile_only], do: opts

  defp with_session_zone(opts, connection),
    do: Keyword.put(opts, :session_zone, fn -> session_zone(connection) end)

  defp session_zone(connection) do
    case execute_statement(connection, "SHOW TIME ZONE", [], []) do
      {:ok, %{rows: [[zone]]}} -> {:ok, zone}
      {:ok, _unreadable} -> {:error, write_error(:execution_failed, :session_time_zone)}
      {:error, reason} -> {:error, write_error(:execution_failed, reason)}
    end
  end

  defp verify_native_constraints(_connection, %Command{native_constraints: []}, _declared, _opts),
    do: :ok

  # `declared` is the relation as the command named it (errors report it).
  defp verify_native_constraints(
         connection,
         %Command{native_constraints: constraints, relation: relation},
         declared,
         opts
       )
       when is_list(constraints) do
    Enum.reduce_while(constraints, :ok, fn native, :ok ->
      case verify_native_constraint(connection, relation, declared, native, opts) do
        :ok -> {:cont, :ok}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp verify_native_constraint(connection, relation, declared, native, opts) do
    with %{adapter: "postgresql", constraint: constraint, category: category} <- native,
         expected_type when is_binary(expected_type) <- native_constraint_type(category),
         {:ok, %{rows: [[^expected_type]]}} <-
           execute_statement(
             connection,
             "SELECT c.contype FROM pg_catalog.pg_constraint c WHERE c.conname OPERATOR(pg_catalog.=) $1::pg_catalog.name AND c.conrelid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($2::pg_catalog.text)",
             [constraint, to_string(relation)],
             Keyword.take(opts, [:timeout, :log])
           ) do
      :ok
    else
      _ ->
        {:error,
         Error.new(
           :native_constraint_unavailable,
           "PostgreSQL cannot attest the declared native constraint for this relation",
           details: %{
             relation: to_string(declared),
             native_constraint: safe_native_constraint(native)
           }
         )}
    end
  end

  defp native_constraint_type(:unique_violation), do: "u"
  defp native_constraint_type(:foreign_key_violation), do: "f"
  defp native_constraint_type(:not_null_violation), do: "n"
  defp native_constraint_type(:check_violation), do: "c"
  defp native_constraint_type(_category), do: nil

  defp safe_native_constraint(%{} = native),
    do: Map.take(native, [:binding_id, :adapter, :constraint, :category])

  defp safe_native_constraint(_native), do: %{}

  @impl true
  def execute_pool(pool_ref, query, params, opts) do
    query = normalize_query(query)
    use_prepared = Keyword.get(opts, :prepared, true)
    cache_key = if use_prepared, do: Selecto.ConnectionPool.generate_cache_key(query), else: nil

    case resolve_live_pool_pid(pool_ref) do
      {:ok, pool_pid} ->
        execute_with_pool_pid(pool_pid, query, params, cache_key, opts)

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl true
  def execute_raw(connection, query, params) do
    cond do
      match?({:pool, _}, connection) ->
        execute_raw_statement(connection, query, params, prepared: false)

      is_atom(connection) and ecto_repo?(connection) ->
        execute_ecto_query(connection, query, params)

      valid_postgrex_connection?(connection) ->
        execute_raw_statement(connection, query, params, [])

      true ->
        {:error,
         Selecto.Error.connection_error("Invalid connection type", %{
           connection: inspect(connection)
         })}
    end
  rescue
    e ->
      {:error, Selecto.Error.from_reason(e)}
  end

  defp execute_raw_statement(connection, query, params, opts) do
    case execute_statement(connection, query, params, opts) do
      {:ok, result} -> {:ok, result}
      {:error, reason} -> {:error, Selecto.Error.from_reason(reason)}
    end
  end

  @impl true
  def placeholder(index), do: ["$", Integer.to_string(index)]

  @impl true
  def bare_sql_names, do: __MODULE__

  @doc false
  # A name as this adapter's generated SQL writes it: bare when
  # Selecto.SqlName allows, quoted otherwise. quote_identifier/1 always quotes.
  def sql_name(identifier) do
    identifier = to_string(identifier)
    if Selecto.SqlName.bare?(identifier), do: identifier, else: quote_identifier(identifier)
  end

  @impl true
  def quote_identifier(identifier) when is_binary(identifier) do
    # Runs for every quoted name of every compile: copy once when there is no
    # quote to double.
    case :binary.match(identifier, "\"") do
      :nomatch -> <<?", identifier::binary, ?">>
      _found -> <<?", :binary.replace(identifier, "\"", "\"\"", [:global])::binary, ?">>
    end
  end

  def quote_identifier(identifier), do: identifier |> to_string() |> quote_identifier()

  @impl true
  def format_datetime(expression, format) when is_binary(format) do
    escaped = String.replace(format, "'", "''")
    ["to_char(", expression, ", '", escaped, "')"]
  end

  @impl true
  def rollup_sql(grouped_clauses), do: ["rollup( ", grouped_clauses, " )"]

  # Rendering takes the zone and today from the operation, never from the query;
  # preparing a read sends no SQL, and encoding and decoding use neither.
  @impl true
  def read_clock_independence, do: __MODULE__

  @impl true
  def supports?(:db_context), do: true

  def supports?(feature) do
    feature in [
      :cte,
      :jsonb,
      :array_ops,
      :array_any_comparison,
      :native_null_ordering,
      :rollup,
      :cube,
      :grouping_sets,
      :right_join,
      :full_join,
      :returning,
      :text_search,
      :window_functions,
      :lateral_join,
      :prefix,
      :stream,
      :stream_batches,
      :function_verification,
      :schema_introspection,
      :materialized_view_refresh,
      :materialized_view_refresh_concurrently,
      :projection_sum,
      :execute_timeout,
      :exact_instant_comparisons,
      :exact_tenant_compare
    ]
  end

  @impl true
  def verify_function(connection, %Selecto.FunctionVerification.Request{} = request, opts) do
    FunctionVerification.verify(
      request,
      opts,
      fn query, params -> introspection_query(connection, query, params) end,
      fn statement, probe_opts -> prepare_function_probe(connection, statement, probe_opts) end
    )
  end

  @impl true
  def refresh_materialized_view(connection, database_name, opts \\ []) do
    with {:ok, quoted_name} <-
           QualifiedIdentifier.quote(database_name, __MODULE__) do
      concurrently = if Keyword.get(opts, :concurrently, false), do: " CONCURRENTLY", else: ""
      query = "REFRESH MATERIALIZED VIEW#{concurrently} #{quoted_name};"

      case introspection_query(connection, query, []) do
        {:ok, result} -> {:ok, result}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  @impl true
  def list_tables(connection, opts \\ []) do
    schema = Keyword.get(opts, :schema, "public")

    query = """
    SELECT table_name
    FROM information_schema.tables
    WHERE table_schema = $1
      AND table_type = 'BASE TABLE'
    ORDER BY table_name
    """

    case introspection_query(connection, query, [schema]) do
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, fn [table_name] -> table_name end)}
      {:error, reason} -> {:error, {:query_failed, reason}}
    end
  end

  @impl true
  def list_relations(connection, opts \\ []) do
    schema = Keyword.get(opts, :schema, "public")
    include_views = Keyword.get(opts, :include_views, false)

    query =
      if include_views do
        """
        SELECT table_name,
               CASE table_type
                 WHEN 'BASE TABLE' THEN 'table'
                 WHEN 'VIEW' THEN 'view'
               END AS source_kind
        FROM information_schema.tables
        WHERE table_schema = $1
          AND table_type IN ('BASE TABLE', 'VIEW')
        UNION ALL
        SELECT matviewname AS table_name,
               'materialized_view' AS source_kind
        FROM pg_catalog.pg_matviews
        WHERE schemaname = $1
        ORDER BY table_name
        """
      else
        """
        SELECT table_name, 'table' AS source_kind
        FROM information_schema.tables
        WHERE table_schema = $1
          AND table_type = 'BASE TABLE'
        ORDER BY table_name
        """
      end

    case introspection_query(connection, query, [schema]) do
      {:ok, %{rows: rows}} ->
        {:ok,
         Enum.map(rows, fn [table_name, source_kind] ->
           %{name: table_name, source_kind: normalize_relation_source_kind(source_kind)}
         end)}

      {:error, reason} ->
        {:error, {:query_failed, reason}}
    end
  end

  @impl true
  def introspect_table(connection, table_name, opts \\ []) do
    schema = Keyword.get(opts, :schema, "public")
    include_associations = Keyword.get(opts, :include_associations, true)
    expand = Keyword.get(opts, :expand, false)
    tenant_field = tenant_field(opts)

    with {:ok, columns} <- get_columns(connection, table_name, schema),
         {:ok, primary_key} <- get_primary_key(connection, table_name, schema),
         {:ok, foreign_keys} <- get_foreign_keys(connection, table_name, schema) do
      fields = Enum.map(columns, & &1.column_name)

      field_types =
        Enum.into(columns, %{}, fn column ->
          {column.column_name, map_pg_type(connection, column.data_type, column.udt_name)}
        end)

      with {:ok, associations} <-
             table_associations(
               connection,
               table_name,
               schema,
               foreign_keys,
               include_associations,
               expand,
               tenant_field
             ),
           {:ok, catalog} <-
             TableCatalog.read(&introspection_query(connection, &1, &2), table_name, schema) do
        {:ok,
         %{
           table_name: table_name,
           schema: schema,
           fields: fields,
           field_types: field_types,
           primary_key: primary_key,
           associations: associations,
           columns: table_column_metadata(columns, field_types, catalog.columns),
           source: :postgresql,
           primary_key_constraint: catalog.primary_key_constraint,
           unique_constraints: catalog.unique_constraints,
           check_constraints: catalog.check_constraints,
           foreign_keys: catalog.foreign_keys,
           indexes: catalog.indexes
         }}
      end
    end
  end

  @plain_column %{identity: nil, generated: false, generated_expression: nil}

  defp table_column_metadata(columns, field_types, facts) do
    Map.new(columns, fn column ->
      facts = Map.get(facts, column.column_name, @plain_column)

      metadata = %{
        type: Map.get(field_types, column.column_name),
        physical_type: TableCatalog.physical_type(column.data_type, column.udt_name),
        nullable: column.is_nullable == "YES",
        default: column.column_default,
        max_length: column.character_maximum_length,
        precision: column.numeric_precision,
        scale: column.numeric_scale
      }

      {column.column_name, Map.merge(metadata, facts)}
    end)
  end

  defp table_associations(
         _connection,
         _table_name,
         _schema,
         _foreign_keys,
         false,
         _expand,
         _tenant_field
       ),
       do: {:ok, %{}}

  defp table_associations(
         connection,
         table_name,
         schema,
         _foreign_keys,
         true,
         true,
         tenant_field
       ) do
    build_expanded_associations(connection, table_name, schema, tenant_field)
  end

  defp table_associations(
         _connection,
         _table_name,
         _schema,
         foreign_keys,
         true,
         false,
         tenant_field
       ),
       do: {:ok, build_associations(foreign_keys, tenant_field)}

  @impl true
  def rollup_literal_order(index), do: [Integer.to_string(index), " asc nulls first"]

  @impl true
  def rollup_sort_fix(connection) do
    case server_version_major(connection) do
      {:ok, major} when is_integer(major) and major >= 18 -> false
      _ -> true
    end
  end

  @impl true
  def stream_scope(%Selecto.Runtime.Context{connection: connection}), do: stream_scope(connection)
  def stream_scope(%DBConnection{}), do: :caller
  def stream_scope(_connection), do: :producer

  @impl true
  def stream(%Selecto.Runtime.Context{connection: connection} = runtime, query, params, opts) do
    with {:ok, opts} <- Selecto.DBContext.prepare(%{runtime: runtime}, opts),
         do: stream(connection, query, params, Keyword.put(opts, :selecto_read, true))
  end

  def stream(connection, query, params, opts) do
    with {:ok, opts} <- raw_context_options(opts) do
      # A clock stream consumes Ecto's existing transaction on its physical
      # checkout. Opening/ending that transaction still goes through the Repo.
      connection =
        if opts[:selecto_read_clock_owned] == true and opts[:selecto_read_stream] == true and
             ecto_repo?(connection),
           do: ecto_connection(connection),
           else: connection

      raw_stream(connection, query, params, opts)
    end
  end

  defp raw_stream(%DBConnection{} = connection, query, params, opts) do
    if DBConnection.status(connection) == :transaction do
      with {:ok, query, opts} <- classify_read(query, opts),
           :ok <-
             if(opts[:selecto_read_clock_owned],
               do: :ok,
               else: host_hand_built(query, read_plan(opts))
             ) do
        guard = &guard_statement(connection, &1, &2)
        plan = connection_plan(read_plan(opts), connection)

        # The read-clock producer owns this transaction. Preserve the ordinary
        # stream's read-only policy, after sampling but before opening a cursor.
        if opts[:selecto_read_stream] do
          open_stream_read(connection, plan.kind != :generated or read_only?(query), opts)
        end

        with {:ok, ms} <- remaining(plan),
             {:ok, prior} <- open_host_read(guard, ms, plan) do
          rows =
            connection
            |> Postgrex.stream(query, params, max_rows: Keyword.get(opts, :max_rows, 500))
            |> Stream.flat_map(&cursor_items(&1.rows, &1.columns, stream_batches?(opts)))
            |> checked_cursor_stream(guard, prior)

          {:ok, rows}
        end
      end
    else
      {:error, stream_in_transaction()}
    end
  end

  defp raw_stream(connection, query, params, opts) do
    # A Selecto read's stream (Selecto.Executor.selecto_read?/1, captured here:
    # the stream's producer runs in its own process) is a read of its own.
    if Selecto.Executor.selecto_read?(opts) do
      with {:ok, query, opts} <- classify_read(query, opts),
           opts = Keyword.put(opts, :selecto_read_stream, true),
           :ok <- stream_refusal(connection) do
        open_stream(connection, query, params, opts)
      end
    else
      open_stream(connection, query, params, opts)
    end
  end

  # Pull one row at a time so driver failures are normalized separately from
  # the host's reducer. Suspended continuations retain the same error boundary.
  defp checked_cursor_stream(cursor, guard, prior) do
    Stream.resource(
      fn ->
        next = fn command ->
          Enumerable.reduce(cursor, command, fn row, _ -> {:suspend, row} end)
        end

        {make_ref(), next}
      end,
      fn {ref, next} ->
        try do
          case checked_cursor_call(fn -> next.({:cont, nil}) end) do
            {:suspended, row, continuation} -> {[row], {ref, continuation}}
            {_finished, _} -> {:halt, {ref, fn command -> {:halted, elem(command, 1)} end}}
          end
        catch
          kind, reason ->
            Process.put({__MODULE__, ref}, :failed)
            :erlang.raise(kind, reason, __STACKTRACE__)
        end
      end,
      fn {ref, next} ->
        # An upstream resource already finalized when its pull raised. Closing
        # that stale continuation again can mask the first SQLSTATE with 25P02.
        unless Process.delete({__MODULE__, ref}) == :failed do
          checked_cursor_call(fn -> next.({:halt, nil}) end)

          case restore_deadline(guard, prior) do
            :ok -> :ok
            {:error, error} -> raise Selecto.Error.from_reason(error)
          end
        end
      end
    )
  end

  defp checked_cursor_call(fun) do
    fun.()
  rescue
    error in Postgrex.Error ->
      {:error, reason} = read_result({:error, error})
      Selecto.Error.raise_stream_failure!(__MODULE__, reason)

    error ->
      Selecto.Error.raise_stream_failure!(__MODULE__, {:query_exception, error.__struct__, nil})
  end

  defp open_stream({:pool, pool_ref}, query, params, opts) do
    case resolve_stream_pool_connection(pool_ref) do
      {:ok, pool_conn} -> {:ok, build_postgrex_cursor_stream(pool_conn, query, params, opts)}
      {:error, details} -> {:error, {:invalid_stream_pool, details}}
    end
  end

  defp open_stream(conn, query, params, opts) when is_pid(conn) do
    if Process.alive?(conn),
      do: {:ok, build_postgrex_cursor_stream(conn, query, params, opts)},
      else: {:error, {:invalid_connection, conn}}
  end

  defp open_stream(conn, query, params, opts) when is_atom(conn) and not is_nil(conn) do
    if valid_named_connection?(conn),
      do: {:ok, build_postgrex_cursor_stream(conn, query, params, opts)},
      else: {:error, {:invalid_connection, conn}}
  end

  defp open_stream(connection, _query, _params, _opts) do
    {:error, {:invalid_connection, connection}}
  end

  @server_version_num_query "show server_version_num"

  # Postgrex keeps the `server_version` the server reports when a connection
  # starts (and again after a reconnect), so a live Postgrex connection's major
  # version is read without a round trip. Each write checks capabilities
  # (twice for a governed one) and configure resolves rollup_sort_fix from it,
  # so querying `server_version_num` every time cost a round trip per check.
  # Connections Postgrex does not manage (Ecto repositories, modules with
  # `query/2`, generic pools) still run the query.
  @impl true
  def server_version_major(connection) do
    fetch_server_version_major(connection)
  end

  @impl true
  def validate_connection(connection) do
    cond do
      is_atom(connection) and not is_nil(connection) ->
        if valid_named_connection?(connection),
          do: :ok,
          else: {:error, "Named Postgrex connection is not registered"}

      match?({:pool, _}, connection) ->
        validate_pool_connection(connection)

      is_pid(connection) ->
        if Process.alive?(connection),
          do: :ok,
          else: {:error, "Postgrex connection process is not alive"}

      true ->
        {:error, "Invalid connection configuration"}
    end
  end

  @impl true
  def connection_info(connection) do
    cond do
      is_atom(connection) and not is_nil(connection) ->
        %{
          type: :postgrex,
          pid: connection,
          status: if(valid_named_connection?(connection), do: :connected, else: :disconnected)
        }

      match?({:pool, _}, connection) ->
        %{
          type: :connection_pool,
          pool_ref: elem(connection, 1),
          status: :connected,
          pool_stats: pool_stats(connection)
        }

      is_pid(connection) ->
        %{
          type: :postgrex,
          pid: connection,
          status: if(Process.alive?(connection), do: :connected, else: :disconnected)
        }

      true ->
        %{type: :unknown, value: connection, status: :invalid}
    end
  end

  @impl true
  def with_connection(pool_ref, fun) when is_function(fun, 1) do
    case resolve_live_pool_pid(pool_ref) do
      {:ok, pool_pid} ->
        try do
          result = fun.(pool_pid)
          {:ok, result}
        rescue
          e ->
            {:error, safe_exception(e)}
        catch
          :exit, reason ->
            {:error,
             Selecto.Error.connection_error(
               "PostgreSQL connection pool exited",
               Selecto.Error.exit_details(reason)
             )}
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl true
  @spec rollback(term(), term()) :: no_return()
  def rollback(connection, reason) when is_atom(connection) do
    if ecto_repo?(connection),
      do: connection.rollback(reason),
      else: raise(ArgumentError, "rollback requires a checked-out transaction connection")
  end

  def rollback(connection, reason), do: Postgrex.rollback(connection, reason)

  @impl true
  def in_transaction?(%Selecto.Runtime.Context{connection: connection}),
    do: in_transaction?(connection)

  def in_transaction?(%DBConnection{} = connection), do: DBConnection.status(connection) != :idle

  def in_transaction?(connection) when is_atom(connection) and not is_nil(connection) do
    ecto_repo?(connection) and
      (not is_nil(ecto_connection(connection)) and ecto_in_transaction?(connection))
  end

  def in_transaction?(_connection), do: false

  @impl true
  def transaction(connection, fun, opts \\ [])

  def transaction(%Selecto.Runtime.Context{connection: connection} = runtime, fun, opts) do
    with {:ok, opts} <- Selecto.DBContext.prepare(%{runtime: runtime}, opts),
         do: transaction(connection, fun, opts)
  end

  def transaction(connection, fun, opts) do
    with {:ok, opts} <- raw_context_options(opts),
         do: raw_transaction(connection, fun, opts)
  end

  defp raw_transaction(%DBConnection{} = connection, fun, opts) when is_function(fun, 1) do
    run_postgrex_transaction(connection, fun, opts)
  end

  defp raw_transaction(connection, fun, opts)
       when is_function(fun, 1) and (is_pid(connection) or is_atom(connection)) do
    cond do
      ecto_repo?(connection) -> run_ecto_transaction(connection, fun, opts)
      valid_postgrex_connection?(connection) -> run_postgrex_transaction(connection, fun, opts)
      true -> transaction_from_managed_pool(connection, fun, opts)
    end
  end

  defp raw_transaction(pool_ref, fun, opts) when is_function(fun, 1) do
    transaction_from_managed_pool(pool_ref, fun, opts)
  end

  defp transaction_from_managed_pool(pool_ref, fun, opts) do
    case resolve_live_pool_pid(pool_ref) do
      {:ok, pool_pid} ->
        run_postgrex_transaction(pool_pid, fun, opts)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp run_postgrex_transaction(connection, fun, opts) do
    run_transaction(connection, fun, opts, &do_run_postgrex_transaction/3, &Postgrex.rollback/2)
  end

  # Both entry points keep their driver's transaction bookkeeping and share
  # the clock stream's completion/halt rollback policy.
  defp run_transaction(connection, fun, opts, transact, rollback) do
    Selecto.Telemetry.span_for(
      [:selecto_db_postgresql, :telemetry, :transaction],
      %{adapter: :postgresql},
      fn ->
        ref = make_ref()

        callback = fn tx ->
          result = fun.(tx)

          if opts[:read_clock_stream],
            do: rollback.(tx, {:read_clock_stream_complete, ref, result}),
            else: result
        end

        case transact.(connection, callback, opts) do
          {:error, {:read_clock_stream_complete, ^ref, result}} -> {:ok, result}
          result -> result
        end
      end
    )
  end

  defp do_run_postgrex_transaction(connection, fun, opts) do
    callback = fun
    fun = fn tx -> with_transaction_metadata(connection, tx, callback) end

    if context = Keyword.get(opts, :selecto_db_context) do
      DBConnection.run(
        connection,
        fn conn ->
          own? = DBConnection.status(conn) == :idle

          if own? do
            Postgrex.transaction(
              conn,
              fn tx ->
                case SelectoDBPostgreSQL.DBContext.admit(
                       &guard_statement(tx, &1, &2),
                       context,
                       true,
                       tx
                     ) do
                  :ok -> fun.(tx)
                  {:error, error} -> Postgrex.rollback(tx, error)
                end
              end,
              opts
            )
          else
            if opts[:read_clock_stream] do
              {:error, stream_in_transaction()}
            else
              with :ok <-
                     SelectoDBPostgreSQL.DBContext.admit(
                       &guard_statement(conn, &1, &2),
                       context,
                       false,
                       conn
                     ),
                   do: Postgrex.transaction(conn, fun, opts)
            end
          end
        end,
        client_cut(opts)
      )
    else
      if opts[:read_clock_stream],
        do: own_stream_transaction(connection, Keyword.get(opts, :timeout, 30_000), fun),
        else: Postgrex.transaction(connection, fun, opts)
    end
  rescue
    e ->
      {:error, safe_exception(e)}
  catch
    :exit, reason ->
      {:error,
       Selecto.Error.connection_error(
         "PostgreSQL connection pool exited",
         Selecto.Error.exit_details(reason)
       )}
  end

  # Builders may configure another query on the same pool while this process
  # holds its only connection. Version metadata must use the held checkout;
  # it is stable for this transaction and never cached beyond its callback.
  defp with_transaction_metadata(connection, tx, fun) do
    key = {__MODULE__, :server_version, connection}
    previous = Process.get(key)
    Process.put(key, cached_server_version_major(tx))

    try do
      fun.(tx)
    after
      if previous, do: Process.put(key, previous), else: Process.delete(key)
    end
  end

  defp run_ecto_transaction(repo, fun, opts) do
    run_transaction(repo, fun, opts, &do_run_ecto_transaction/3, fn _tx, reason ->
      repo.rollback(reason)
    end)
  end

  defp do_run_ecto_transaction(repo, fun, opts) do
    if context = Keyword.get(opts, :selecto_db_context) do
      repo.checkout(
        fn ->
          caller_owned? = ecto_in_transaction?(repo)

          admission = fn own? ->
            SelectoDBPostgreSQL.DBContext.admit(
              &execute_ecto_guard(repo, &1, &2, []),
              context,
              own?,
              ecto_connection(repo)
            )
          end

          if caller_owned? do
            with :ok <- admission.(false), do: repo.transaction(fn -> fun.(repo) end, opts)
          else
            repo.transaction(
              fn ->
                case admission.(true) do
                  :ok -> fun.(repo)
                  {:error, error} -> repo.rollback(error)
                end
              end,
              opts
            )
          end
        end,
        Keyword.take(opts, [:timeout])
      )
    else
      repo.checkout(
        fn ->
          if ecto_in_transaction?(repo),
            do: {:ok, fun.(repo)},
            else: repo.transaction(fn -> fun.(repo) end, opts)
        end,
        Keyword.take(opts, [:timeout])
      )
    end
  rescue
    exception -> {:error, safe_exception(exception)}
  catch
    :exit, reason ->
      {:error,
       Selecto.Error.connection_error(
         "PostgreSQL connection pool exited",
         Selecto.Error.exit_details(reason)
       )}
  end

  defp normalize_relation_source_kind("table"), do: :table
  defp normalize_relation_source_kind("view"), do: :view
  defp normalize_relation_source_kind("materialized_view"), do: :materialized_view
  defp normalize_relation_source_kind(other), do: other

  @impl true
  def start_pool(connection_config, pool_config, pool_name) do
    if Enum.any?(Selecto.DBContext.keys(), &Keyword.has_key?(connection_config, &1)) do
      # Selecto.configure separates trusted declarations before managed pool
      # construction. Direct pool users wrap the returned pool in DBContext.
      {:error, Selecto.DBContext.error(:invalid_db_context)}
    else
      do_start_pool(connection_config, pool_config, pool_name)
    end
  end

  defp do_start_pool(connection_config, pool_config, pool_name) do
    case Selecto.ConnectionPool.get_manager_pid_by_name(pool_name) do
      {:ok, manager_pid} ->
        Selecto.ConnectionPool.build_pool_ref_from_manager(manager_pid)

      :error ->
        dbconnection_opts = [
          name: pool_name,
          pool: DBConnection.ConnectionPool,
          pool_size: pool_config[:pool_size],
          pool_overflow: pool_config[:max_overflow],
          timeout: pool_config[:connection_timeout],
          queue_target: pool_config[:checkout_timeout],
          queue_interval: 1000
        ]

        postgrex_opts = Keyword.merge(connection_config, dbconnection_opts)

        case start_postgrex_connection(postgrex_opts) do
          {:ok, pool_pid, started_new_pool?} ->
            manager_opts = [
              adapter: __MODULE__,
              pool_pid: pool_pid,
              pool_name: pool_name,
              pool_config: pool_config,
              connection_config: connection_config
            ]

            start_pool_manager(manager_opts, pool_pid, started_new_pool?)

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  defp start_pool_manager(manager_opts, pool_pid, started_new_pool?) do
    case Selecto.ConnectionPool.start_manager(manager_opts) do
      {:ok, manager_pid, :started} ->
        Selecto.ConnectionPool.build_pool_ref_from_manager(manager_pid)

      {:ok, manager_pid, :existing} ->
        if started_new_pool?, do: GenServer.stop(pool_pid)
        Selecto.ConnectionPool.build_pool_ref_from_manager(manager_pid)

      {:error, reason} ->
        if started_new_pool?, do: GenServer.stop(pool_pid)
        {:error, reason}
    end
  end

  defp normalize_query(%Control{} = control),
    do: control_sql(control) || raise(ArgumentError, "not a transaction statement")

  defp normalize_query(query) when is_binary(query), do: query
  defp normalize_query(query), do: IO.iodata_to_binary(query)

  defp resolve_live_pool_pid({:pool, pool_ref}), do: resolve_live_pool_pid(pool_ref)

  defp resolve_live_pool_pid(pool_ref) do
    case Selecto.ConnectionPool.get_pool_pid(pool_ref) do
      {:ok, pool_pid} when is_pid(pool_pid) ->
        if Process.alive?(pool_pid) do
          {:ok, pool_pid}
        else
          {:error,
           Selecto.Error.connection_error("PostgreSQL connection pool is not available", %{
             reason: :pool_process_not_alive
           })}
        end

      {:ok, _pool_pid} ->
        {:error,
         Selecto.Error.connection_error("PostgreSQL connection pool is not available", %{
           reason: :invalid_pool_process
         })}

      {:error, reason} ->
        {:error, reason}
    end
  end

  # An Ecto repository is a supervision tree, not a DBConnection process. Route it
  # through Ecto when the host application has Ecto available; keep it optional so
  # native Postgrex users do not need Ecto in their dependency graph.
  defp execute_module_connection(connection, query, params, opts) do
    if ecto_repo?(connection) do
      execute_ecto_query(connection, query, params)
    else
      query_postgrex(connection, query, params, opts)
    end
  end

  # Whether the checked-out connection is in a transaction, as the server
  # reported it: Repo.in_transaction?/0 only knows of Repo.transaction/1, and
  # is false under the SQL Sandbox and after a raw BEGIN. Selecto must never
  # COMMIT a transaction it did not open.
  defp ecto_in_transaction?(repo) do
    case ecto_connection(repo) do
      %DBConnection{} = connection -> DBConnection.status(connection) != :idle
      nil -> transaction_open?(&execute_ecto_query(repo, &1, &2))
    end
  end

  # {Ecto.Adapters.SQL, pool} is Ecto's own process key for a checked-out
  # connection: private, read here because nothing public gives its status.
  # Checked on ecto_sql 3.13.4 and 3.14.0. If it moves this returns nil and
  # transaction_open?/1 asks the server.
  defp ecto_connection(repo) do
    dynamic =
      if module_exports?(repo, :get_dynamic_repo, 0), do: repo.get_dynamic_repo(), else: repo

    ecto_adapter = Ecto.Adapter

    lookup_meta = Function.capture(ecto_adapter, :lookup_meta, 1)

    case lookup_meta.(dynamic) do
      %{pid: pool} -> Process.get({Ecto.Adapters.SQL, pool})
      _other -> nil
    end
  rescue
    _no_repo -> nil
  end

  # A connection with no status to read: the server's answer. SAVEPOINT works
  # in a transaction and fails outside one; anything else counts as a
  # transaction, whose savepoint then refuses rather than COMMIT.
  defp transaction_open?(execute) do
    name = "selecto_probe_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)

    case execute.(control("SAVEPOINT " <> name), []) do
      {:ok, _} ->
        _ = execute.(control("RELEASE SAVEPOINT " <> name), [])
        true

      {:error, %{postgres: %{code: :no_active_sql_transaction}}} ->
        false

      _other ->
        true
    end
  end

  # Admission binds contain private request values. The pinned driver handle
  # bypasses Ecto's query logger and telemetry metadata entirely.
  defp execute_ecto_guard(repo, sql, params, opts) do
    case ecto_connection(repo) do
      %DBConnection{} = connection ->
        guard_statement(connection, sql, params)

      _ ->
        execute_ecto_query(
          repo,
          sql,
          params,
          Keyword.merge(opts, log: false, telemetry_event: nil)
        )
    end
  end

  # The Sandbox wraps each query in a savepoint of its own and releases it,
  # which would take the adapter's savepoints with it.
  defp execute_ecto_query(repo, query, params, opts \\ [])

  defp execute_ecto_query(repo, %ReadOpening{} = opening, [], opts) do
    execute_ecto_query(repo, read_opening_sql(opening), [], Keyword.put(opts, :query_type, :text))
  end

  defp execute_ecto_query(repo, %Control{} = control, params, opts) do
    case control_sql(control) do
      nil ->
        {:error, {:invalid_statement, :control}}

      sql ->
        execute_ecto_query(repo, sql, params, Keyword.put(opts, :sandbox_subtransaction, false))
    end
  end

  defp execute_ecto_query(repo, query, params, opts) do
    statement = query |> normalize_query()

    query = Function.capture(ecto_sql_module(), :query, 4)

    case query.(repo, statement, params, opts) do
      {:ok, result} -> {:ok, normalize_result(result)}
      {:error, reason} -> {:error, reason}
    end
  rescue
    exception -> {:error, {:query_exception, exception.__struct__, Exception.message(exception)}}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp ecto_repo?(module) when is_atom(module) do
    module_exports?(module, :__adapter__, 0) and module_exports?(ecto_sql_module(), :query, 3)
  end

  defp ecto_repo?(_), do: false

  defp ecto_sql_module, do: :"Elixir.Ecto.Adapters.SQL"

  defp module_exports?(module, function, arity) do
    case :code.ensure_loaded(module) do
      {:module, ^module} -> function_exported?(module, function, arity)
      {:error, _reason} -> false
    end
  end

  defp valid_named_connection?(connection) when is_atom(connection) and not is_nil(connection) do
    ecto_repo?(connection) or module_exports?(connection, :query, 2) or
      named_postgrex_connection?(connection)
  end

  defp valid_named_connection?(_connection), do: false

  defp named_postgrex_connection?(connection) do
    with pid when is_pid(pid) <- Process.whereis(connection),
         {:dictionary, dictionary} <- Process.info(pid, :dictionary) do
      Keyword.get(dictionary, :connection_module) == Postgrex.Protocol
    else
      _other -> false
    end
  end

  defp valid_postgrex_connection?(connection) when is_pid(connection),
    do: Process.alive?(connection)

  defp valid_postgrex_connection?(connection), do: valid_named_connection?(connection)

  defp connect_postgrex(opts) do
    with {:ok, _started_apps} <- Application.ensure_all_started(:postgrex) do
      Postgrex.start_link(opts)
    end
  rescue
    exception ->
      {:error, {:invalid_connection_options, exception.__struct__, Exception.message(exception)}}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp query_postgrex(connection, %ReadOpening{} = opening, [], opts) do
    run_postgrex(
      connection,
      read_opening_sql(opening),
      [],
      opts |> unnamed() |> Keyword.put(:query_type, :text)
    )
  end

  defp query_postgrex(connection, %Control{} = control, [], opts) do
    case control_sql(control) do
      nil ->
        {:error, {:invalid_statement, :control}}

      sql ->
        run_postgrex(
          connection,
          sql,
          [],
          opts |> unnamed() |> Keyword.put(:query_type, :text)
        )
    end
  end

  defp query_postgrex(connection, query, params, opts) do
    statement = query |> normalize_query()
    run_postgrex_statement(connection, statement, params, opts)
  end

  defp run_postgrex_statement(connection, statement, params, opts) do
    cache_opts = statement_cache_opts_for_statement(statement, opts)

    if WriteParameter.marked?(params) do
      run_postgrex_marked(connection, statement, params, cache_opts)
    else
      run_postgrex_unmarked(connection, statement, params, cache_opts)
    end
  end

  defp run_postgrex(connection, statement, params, opts) do
    if WriteParameter.marked?(params),
      do: run_postgrex_marked(connection, statement, params, opts),
      else: run_postgrex_unmarked(connection, statement, params, opts)
  end

  defp run_postgrex_marked(connection, statement, params, opts) do
    case WriteParameter.query(connection, statement, params, opts) do
      {:ok, result} -> {:ok, normalize_result(result)}
      {:error, reason} -> {:error, reason}
    end
  rescue
    exception -> {:error, {:query_exception, exception.__struct__, Exception.message(exception)}}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp run_postgrex_unmarked(connection, statement, params, opts) do
    case cached_query(connection, statement, params, opts) do
      {:ok, result} -> {:ok, normalize_result(result)}
      {:error, reason} -> {:error, reason}
    end
  rescue
    exception -> {:error, {:query_exception, exception.__struct__, Exception.message(exception)}}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  # A named statement the server no longer has (26000: DISCARD ALL, DEALLOCATE,
  # a pooler that moved the session) or whose result type changed under it
  # (0A000, after DDL) failed before it ran: Postgrex has dropped its copy, so
  # running it again prepares it again. Postgrex retries 0A000 itself; 26000 it
  # returns. A name the session already holds from elsewhere (42P05) cannot be
  # prepared at all: that statement runs unnamed. Inside a transaction the
  # error has aborted it and stands.
  defp cached_query(connection, statement, params, opts) do
    postgrex_opts =
      opts
      |> Keyword.delete(:selecto_retry_stale_write)
      |> Keyword.delete(:selecto_force_prepare_write)

    case Postgrex.query(connection, statement, params, postgrex_opts) do
      {:error, %Postgrex.Error{postgres: %{pg_code: code} = postgres} = pg_error} = error ->
        retry_invalidated_query(
          connection,
          statement,
          params,
          opts,
          postgrex_opts,
          {code, postgres, pg_error},
          error
        )

      result ->
        result
    end
  end

  defp retry_invalidated_query(
         connection,
         statement,
         params,
         opts,
         postgrex_opts,
         {code, postgres, pg_error},
         error
       ) do
    with true <- Keyword.has_key?(postgrex_opts, :cache_statement),
         retry when retry != :stands <- invalidated(code, postgres) do
      cond do
        retryable?(connection) ->
          retry_opts = if retry == :unnamed, do: unnamed(postgrex_opts), else: postgrex_opts
          Postgrex.query(connection, statement, params, retry_opts)

        Keyword.get(opts, :selecto_retry_stale_write, false) ->
          {:error, %WriteParameter.StaleStatement{error: pg_error, mode: retry}}

        true ->
          error
      end
    else
      _stands -> error
    end
  end

  defp invalidated("26000", _postgres), do: :prepare
  defp invalidated("0A000", %{message: "cached plan must not change result type"}), do: :prepare
  defp invalidated("42P05", _postgres), do: :unnamed
  defp invalidated(_code, _postgres), do: :stands

  defp retryable?(%DBConnection{} = connection), do: DBConnection.status(connection) == :idle
  defp retryable?(_pool), do: true

  @default_statement_cache_slots 256
  @default_slot_names List.to_tuple(
                        for i <- 0..(@default_statement_cache_slots - 1), do: "selecto_#{i}"
                      )

  @doc false
  # Postgrex options for one statement under the `:statement_cache` setting.
  #
  # On (the default, 256 slots), the statement is prepared once per connection
  # under a name and later executions send only Bind/Execute, one round trip,
  # as Ecto's default `prepare: :named` does. Off (`false` or `0`), every
  # statement is prepared unnamed: Parse/Describe, then Bind/Execute.
  # The name is a hash slot of the SQL, so each connection holds at most
  # `slots` prepared statements however many query shapes the application
  # builds; two shapes sharing a slot replace each other (Postgrex compares the
  # statement text). A statement with a `:comment` or `prepared: false`
  # (introspection) stays unnamed. Write statements with `WriteParameter` use
  # the same bounded hash slots and evict/re-describe on DDL or invalidation.
  #
  # Named statements need a session per connection: a transaction-mode
  # connection pooler (PgBouncer before 1.21, or without
  # max_prepared_statements) cannot use them, so turn it off there.
  #
  # Server code swapping a named statement is outside the host/database-owner
  # threat model.
  def statement_cache_opts(statement, _params, opts) do
    statement_cache_opts_for_statement(statement, opts)
  end

  defp statement_cache_opts_for_statement(statement, opts) do
    slots = statement_cache_slots()

    if slots == 0 or Keyword.has_key?(opts, :comment) or Keyword.get(opts, :prepared) == false do
      unnamed(opts)
    else
      name =
        if slots == @default_statement_cache_slots,
          do:
            elem(@default_slot_names, :erlang.phash2(statement, @default_statement_cache_slots)),
          else: "selecto_" <> Integer.to_string(:erlang.phash2(statement, slots))

      Keyword.put(opts, :cache_statement, name)
    end
  end

  defp statement_cache_slots do
    case Application.get_env(:selecto_db_postgresql, :statement_cache, true) do
      true -> @default_statement_cache_slots
      slots when is_integer(slots) and slots > 0 -> slots
      _off -> 0
    end
  end

  @doc false
  # A statement that is never named, whatever the setting: adapter-owned
  # transaction controls and a read's opening take the simple protocol, and a
  # described write parameter needs a fresh description.
  def unnamed(opts), do: Keyword.delete(opts, :cache_statement)

  # A transaction statement of the adapter's own, marked: only a statement
  # built this way takes the simple protocol, which would run anything after a
  # semicolon. Text is never classified by what it starts with, and the mark
  # carries one of these statements or none: control_sql/1 checks it again.
  defp control(sql) when is_binary(sql) do
    true = control_sql?(sql)
    %Control{sql: sql}
  end

  defp control_sql(%Control{sql: sql}) when is_binary(sql),
    do: if(control_sql?(sql), do: sql)

  defp control_sql?(sql),
    do:
      Regex.match?(
        ~r/\A(?:BEGIN|ROLLBACK|SET TRANSACTION READ (?:ONLY|WRITE)|(?:SAVEPOINT|RELEASE SAVEPOINT) selecto_[a-z]+_[0-9a-f]{16})\z/,
        sql
      )

  defp introspection_query(connection, query, params) do
    case connection do
      %{query_fun: query_fun} when is_function(query_fun, 3) ->
        query_fun.(query, params, prepared: false)

      _ ->
        execute_statement(connection, query, params, prepared: false)
    end
  end

  defp prepare_function_probe(%{prepare_fun: prepare_fun}, statement, opts)
       when is_function(prepare_fun, 2) do
    prepare_fun.(statement, opts)
  end

  defp prepare_function_probe(connection, statement, opts) do
    with {:ok, target} <- function_probe_target(connection) do
      DBConnection.run(target, fn checked_out_connection ->
        describe_function_probe(checked_out_connection, statement, opts)
      end)
    end
  rescue
    exception -> {:error, {:probe_exception, exception.__struct__}}
  catch
    :exit, _reason -> {:error, :probe_connection_exit}
  end

  defp describe_function_probe(connection, statement, opts) do
    with {:ok, query} <- Postgrex.prepare(connection, "", statement, opts) do
      probe = %{columns: query.columns || [], result_oids: query.result_oids || []}

      case Postgrex.close(connection, query, opts) do
        :ok -> {:ok, probe}
        {:error, reason} -> {:error, reason}
      end
    end
  end

  defp function_probe_target({:pool, pool_ref}), do: resolve_live_pool_pid(pool_ref)
  defp function_probe_target(%DBConnection{} = connection), do: {:ok, connection}

  defp function_probe_target(connection) when is_pid(connection) do
    if Process.alive?(connection),
      do: {:ok, connection},
      else: {:error, :invalid_probe_connection}
  end

  defp function_probe_target(connection) when is_atom(connection) and not is_nil(connection) do
    cond do
      ecto_repo?(connection) -> ecto_pool_target(connection)
      is_pid(Process.whereis(connection)) -> {:ok, connection}
      true -> {:error, :invalid_probe_connection}
    end
  end

  defp function_probe_target(_connection), do: {:error, :unsupported_probe_connection}

  defp ecto_pool_target(repo) do
    ecto_adapter = :"Elixir.Ecto.Adapter"

    if module_exports?(ecto_adapter, :lookup_meta, 1) do
      lookup_meta = Function.capture(ecto_adapter, :lookup_meta, 1)

      case lookup_meta.(repo) do
        %{pid: pool_pid} when is_pid(pool_pid) -> {:ok, pool_pid}
        _metadata -> {:error, :unsupported_ecto_pool}
      end
    else
      {:error, :unsupported_ecto_pool}
    end
  end

  defp get_columns(connection, table_name, schema) do
    query = """
    SELECT
      column_name,
      data_type,
      udt_name,
      is_nullable,
      column_default,
      character_maximum_length,
      numeric_precision,
      numeric_scale,
      ordinal_position
    FROM information_schema.columns
    WHERE table_schema = $1 AND table_name = $2
    ORDER BY ordinal_position
    """

    case introspection_query(connection, query, [schema, table_name]) do
      {:ok, %{rows: rows}} ->
        {:ok,
         Enum.map(rows, fn [
                             column_name,
                             data_type,
                             udt_name,
                             is_nullable,
                             column_default,
                             max_length,
                             precision,
                             scale,
                             _ordinal_position
                           ] ->
           %{
             column_name: Identifier.to_atom!(column_name),
             data_type: data_type,
             udt_name: udt_name,
             is_nullable: is_nullable,
             column_default: column_default,
             character_maximum_length: max_length,
             numeric_precision: precision,
             numeric_scale: scale
           }
         end)}

      {:error, reason} ->
        {:error, {:columns_query_failed, reason}}
    end
  end

  defp get_primary_key(connection, table_name, schema) do
    query = """
    SELECT a.attname
    FROM pg_index i
    JOIN pg_attribute a ON a.attrelid = i.indrelid
      AND a.attnum = ANY(i.indkey)
    WHERE i.indrelid = (quote_ident($1) || '.' || quote_ident($2))::regclass
      AND i.indisprimary
    ORDER BY a.attnum
    """

    case introspection_query(connection, query, [schema, table_name]) do
      {:ok, %{rows: []}} -> {:ok, nil}
      {:ok, %{rows: [[single_key]]}} -> {:ok, Identifier.to_atom!(single_key)}
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, fn [key] -> Identifier.to_atom!(key) end)}
      {:error, reason} -> {:error, {:primary_key_query_failed, reason}}
    end
  end

  defp get_foreign_keys(connection, table_name, schema) do
    query = """
    SELECT
      c.conname::text,
      a.attname::text,
      fn.nspname::text,
      ft.relname::text,
      fa.attname::text
    FROM pg_catalog.pg_constraint AS c
    JOIN pg_catalog.pg_class AS t ON t.oid = c.conrelid
    JOIN pg_catalog.pg_namespace AS n ON n.oid = t.relnamespace
    JOIN pg_catalog.pg_class AS ft ON ft.oid = c.confrelid
    JOIN pg_catalog.pg_namespace AS fn ON fn.oid = ft.relnamespace
    CROSS JOIN LATERAL unnest(c.conkey, c.confkey)
      WITH ORDINALITY AS k(attnum, foreign_attnum, position)
    JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
    JOIN pg_catalog.pg_attribute AS fa
      ON fa.attrelid = c.confrelid AND fa.attnum = k.foreign_attnum
    WHERE c.contype = 'f' AND n.nspname = $1 AND t.relname = $2
    ORDER BY c.conname, k.position
    """

    case introspection_query(connection, query, [schema, table_name]) do
      {:ok, %{rows: rows}} ->
        {:ok,
         Enum.map(rows, fn [
                             constraint_name,
                             column_name,
                             foreign_schema,
                             foreign_table,
                             foreign_col
                           ] ->
           %{
             constraint_name: constraint_name,
             column_name: Identifier.to_atom!(column_name),
             foreign_table_schema: foreign_schema,
             foreign_table_name: foreign_table,
             foreign_column_name: Identifier.to_atom!(foreign_col)
           }
         end)}

      {:error, reason} ->
        {:error, {:foreign_keys_query_failed, reason}}
    end
  end

  defp get_reverse_foreign_keys(connection, table_name, schema) do
    query = """
    SELECT
      t.relname::text,
      a.attname::text,
      fa.attname::text,
      c.conname::text
    FROM pg_catalog.pg_constraint AS c
    JOIN pg_catalog.pg_class AS t ON t.oid = c.conrelid
    JOIN pg_catalog.pg_namespace AS n ON n.oid = t.relnamespace
    JOIN pg_catalog.pg_class AS ft ON ft.oid = c.confrelid
    JOIN pg_catalog.pg_namespace AS fn ON fn.oid = ft.relnamespace
    CROSS JOIN LATERAL unnest(c.conkey, c.confkey)
      WITH ORDINALITY AS k(attnum, foreign_attnum, position)
    JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
    JOIN pg_catalog.pg_attribute AS fa
      ON fa.attrelid = c.confrelid AND fa.attnum = k.foreign_attnum
    WHERE c.contype = 'f' AND n.nspname = $1 AND fn.nspname = $1 AND ft.relname = $2
    ORDER BY t.relname, c.conname, k.position
    """

    case introspection_query(connection, query, [schema, table_name]) do
      {:ok, %{rows: rows}} ->
        {:ok,
         Enum.map(rows, fn [
                             referencing_table,
                             referencing_column,
                             referenced_column,
                             constraint_name
                           ] ->
           %{
             referencing_table: referencing_table,
             referencing_column: Identifier.to_atom!(referencing_column),
             referenced_column: Identifier.to_atom!(referenced_column),
             constraint_name: constraint_name
           }
         end)}

      {:error, reason} ->
        {:error, {:reverse_foreign_keys_query_failed, reason}}
    end
  end

  defp build_associations(foreign_keys, tenant_field) do
    foreign_keys
    |> key_pairs(&{&1.column_name, &1.foreign_column_name}, tenant_field)
    |> Map.new(fn {foreign_key, keys} ->
      association_name =
        keys.owner_key
        |> Atom.to_string()
        |> String.replace_suffix("_id", "")
        |> Identifier.to_atom!()

      related_module_name = table_name_to_module(foreign_key.foreign_table_name)

      {association_name,
       Map.merge(keys, %{
         type: :belongs_to,
         association_type: :belongs_to,
         related_schema: related_module_name,
         related_module_name: related_module_name,
         related_table: foreign_key.foreign_table_name,
         queryable: Identifier.to_atom!(foreign_key.foreign_table_name),
         field: association_name,
         join_type: :inner,
         is_through: false,
         constraint_name: foreign_key.constraint_name
       })}
    end)
  end

  # Each foreign key with the columns that its association pairs, in the order of the key.
  # An association has a place for one pair (`owner_key`, `related_key`) and for a second
  # one (`source_scope_key`, `target_scope_key`). The tenant's pair comes last, and
  # `unpaired_keys` names the pairs that are left.
  defp key_pairs(foreign_keys, pair, tenant_field) do
    foreign_keys
    |> Enum.chunk_by(&{&1[:referencing_table], &1.constraint_name})
    |> Enum.map(fn [foreign_key | _rest] = columns ->
      {tenant, own} =
        columns |> Enum.map(pair) |> Enum.split_with(&tenant_pair?(&1, tenant_field))

      [{owner, related} | rest] = Enum.reverse(own) ++ tenant
      {foreign_key, scope_keys(%{owner_key: owner, related_key: related}, rest)}
    end)
  end

  defp scope_keys(keys, []), do: keys

  defp scope_keys(keys, [{source, target} | unpaired]) do
    keys = Map.merge(keys, %{source_scope_key: source, target_scope_key: target})
    if unpaired == [], do: keys, else: Map.put(keys, :unpaired_keys, unpaired)
  end

  defp build_expanded_associations(connection, table_name, schema, tenant_field) do
    with {:ok, foreign_keys} <- get_foreign_keys(connection, table_name, schema),
         {:ok, reverse_foreign_keys} <- get_reverse_foreign_keys(connection, table_name, schema),
         {:ok, junction_tables} <- detect_junction_tables(connection, schema, tenant_field) do
      belongs_to = build_associations(foreign_keys, tenant_field)

      has_many =
        reverse_foreign_keys
        |> key_pairs(&{&1.referenced_column, &1.referencing_column}, tenant_field)
        |> Map.new(fn {reverse_foreign_key, keys} ->
          association_name = Identifier.to_atom!(reverse_foreign_key.referencing_table)
          related_module_name = table_name_to_module(reverse_foreign_key.referencing_table)

          {association_name,
           Map.merge(keys, %{
             type: :has_many,
             association_type: :has_many,
             related_schema: related_module_name,
             related_module_name: related_module_name,
             related_table: reverse_foreign_key.referencing_table,
             queryable: Identifier.to_atom!(reverse_foreign_key.referencing_table),
             field: association_name,
             join_type: :left,
             is_through: false,
             constraint_name: reverse_foreign_key.constraint_name
           })}
        end)

      many_to_many =
        junction_tables
        |> Enum.filter(fn junction -> table_name in junction.tables end)
        |> Enum.flat_map(&junction_associations(&1, table_name))
        |> Map.new()

      {:ok, belongs_to |> Map.merge(has_many) |> Map.merge(many_to_many)}
    end
  end

  defp junction_associations(junction, table_name) do
    {this_foreign_keys, other_foreign_keys} =
      Enum.split_with(junction.foreign_keys, fn foreign_key ->
        foreign_key.foreign_table_name == table_name
      end)

    for this <- Enum.take(this_foreign_keys, 1), other <- other_foreign_keys do
      association_name = Identifier.to_atom!(other.foreign_table_name)
      related_module_name = table_name_to_module(other.foreign_table_name)

      association = %{
        type: :many_to_many,
        association_type: :many_to_many,
        related_schema: related_module_name,
        related_module_name: related_module_name,
        related_table: other.foreign_table_name,
        queryable: association_name,
        field: association_name,
        owner_key: this.foreign_column_name,
        related_key: other.foreign_column_name,
        join_type: :left,
        is_through: false,
        join_through: junction.table,
        join_keys: [
          {this.column_name, this.foreign_column_name},
          {other.column_name, other.foreign_column_name}
        ]
      }

      {association_name,
       Map.merge(association, junction_scope(junction.tenant_keys, this, other))}
    end
  end

  # The tenant's columns, where both foreign keys of the join table have them.
  defp junction_scope(tenant_keys, this, other) do
    keys =
      for foreign_key <- [this, other],
          do: Enum.find(tenant_keys, &(&1.constraint_name == foreign_key.constraint_name))

    case keys do
      [%{column_name: column} = source, %{column_name: column} = target] ->
        %{
          source_scope_key: source.foreign_column_name,
          through_scope_key: column,
          target_scope_key: target.foreign_column_name
        }

      _not_both ->
        %{}
    end
  end

  defp detect_junction_tables(connection, schema, tenant_field) do
    with {:ok, tables} <- list_tables(connection, schema: schema) do
      Enum.reduce_while(tables, {:ok, []}, fn table, {:ok, junction_tables} ->
        collect_junction_table(connection, table, schema, tenant_field, junction_tables)
      end)
      |> case do
        {:ok, junction_tables} -> {:ok, Enum.reverse(junction_tables)}
        {:error, _reason} = error -> error
      end
    end
  end

  defp collect_junction_table(connection, table, schema, tenant_field, junction_tables) do
    case analyze_junction_table(connection, table, schema, tenant_field) do
      {:ok, junction_table} -> {:cont, {:ok, [junction_table | junction_tables]}}
      {:error, :not_junction_table} -> {:cont, {:ok, junction_tables}}
      {:error, reason} -> {:halt, {:error, {:junction_introspection_failed, table, reason}}}
    end
  end

  defp analyze_junction_table(connection, table, schema, tenant_field) do
    with {:ok, columns} <- get_columns(connection, table, schema),
         {:ok, foreign_keys} <- get_foreign_keys(connection, table, schema),
         {:ok, primary_key} <- get_primary_key(connection, table, schema),
         {tenant_keys, foreign_keys} =
           Enum.split_with(
             foreign_keys,
             &tenant_pair?({&1.column_name, &1.foreign_column_name}, tenant_field)
           ),
         true <- junction_table?(columns, foreign_keys, tenant_field) do
      primary_key_fields = normalize_primary_keys(primary_key)
      foreign_key_fields = Enum.map(foreign_keys, & &1.column_name)
      all_fields = Enum.map(columns, & &1.column_name)

      {:ok,
       %{
         table: table,
         foreign_keys: foreign_keys,
         tenant_keys: tenant_keys,
         primary_key: primary_key,
         extra_columns: all_fields -- Enum.uniq(primary_key_fields ++ foreign_key_fields),
         tables: Enum.map(foreign_keys, & &1.foreign_table_name)
       }}
    else
      false -> {:error, :not_junction_table}
      {:error, reason} -> {:error, reason}
    end
  end

  # The column that says whose row it is, by the name that a generated domain looks for.
  defp tenant_field(opts), do: to_string(opts[:tenant_field] || "tenant_id")

  # A join table may have a tenant column, with a foreign key of its own or as part of
  # the other two.
  defp tenant_pair?({column, foreign_column}, tenant_field),
    do: tenant_field in [Atom.to_string(column), Atom.to_string(foreign_column)]

  defp junction_table?(columns, foreign_keys, tenant_field) do
    foreign_key_fields = MapSet.new(Enum.map(foreign_keys, & &1.column_name))

    data_fields =
      columns
      |> Enum.map(& &1.column_name)
      |> Enum.reject(fn field ->
        field_name = Atom.to_string(field)

        field_name in ["id", "inserted_at", "updated_at", "created_at", tenant_field] or
          String.ends_with?(field_name, "_at")
      end)

    length(foreign_keys) == 2 and Enum.all?(data_fields, &MapSet.member?(foreign_key_fields, &1))
  end

  defp normalize_primary_keys(primary_key) when is_list(primary_key), do: primary_key
  defp normalize_primary_keys(primary_key) when is_atom(primary_key), do: [primary_key]
  defp normalize_primary_keys(_), do: []

  @introspected_scalar_types %{
    "smallint" => :integer,
    "integer" => :integer,
    "bigint" => :integer,
    "smallserial" => :integer,
    "serial" => :integer,
    "bigserial" => :integer,
    "numeric" => :decimal,
    "decimal" => :decimal,
    "real" => :float,
    "double precision" => :float,
    "character varying" => :string,
    "character" => :string,
    "text" => :string,
    "citext" => :string,
    "boolean" => :boolean,
    "date" => :date,
    "time without time zone" => :time,
    "time with time zone" => :time,
    "timestamp without time zone" => :naive_datetime,
    "timestamp with time zone" => :utc_datetime,
    "json" => :jsonb,
    "jsonb" => :jsonb,
    "uuid" => :binary_id
  }

  defp map_pg_type(connection, "ARRAY", udt_name) do
    {:array,
     map_pg_type(
       connection,
       base_data_type_for_array(udt_name),
       normalize_array_udt(udt_name)
     )}
  end

  defp map_pg_type(connection, "USER-DEFINED", udt_name),
    do: map_user_defined_type(connection, udt_name)

  defp map_pg_type(connection, data_type, udt_name) do
    case Map.fetch(@introspected_scalar_types, data_type) do
      {:ok, type} -> type
      :error -> map_udt_fallback(connection, data_type, udt_name)
    end
  end

  defp map_udt_fallback(connection, _data_type, udt_name) when is_binary(udt_name) do
    case map_user_defined_type(connection, udt_name) do
      :string -> :string
    end
  end

  defp map_udt_fallback(_connection, _data_type, _udt_name), do: :string

  defp map_user_defined_type(connection, udt_name) do
    case get_enum_values(connection, udt_name) do
      {:ok, [_ | _]} -> :string
      _ -> :string
    end
  end

  defp get_enum_values(connection, enum_type_name) do
    query = """
    SELECT e.enumlabel
    FROM pg_type t
    JOIN pg_enum e ON t.oid = e.enumtypid
    WHERE t.typname = $1
    ORDER BY e.enumsortorder
    """

    case introspection_query(connection, query, [enum_type_name]) do
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, fn [label] -> label end)}
      {:error, reason} -> {:error, {:enum_values_query_failed, reason}}
    end
  end

  @array_base_types %{
    "int2" => "smallint",
    "int4" => "integer",
    "int8" => "bigint",
    "varchar" => "character varying",
    "text" => "text",
    "bool" => "boolean",
    "uuid" => "uuid",
    "jsonb" => "jsonb",
    "json" => "json",
    "numeric" => "numeric",
    "date" => "date",
    "timestamp" => "timestamp without time zone",
    "timestamptz" => "timestamp with time zone"
  }

  defp base_data_type_for_array(<<base::binary>>) do
    Map.get(@array_base_types, normalize_array_udt(base), "USER-DEFINED")
  end

  defp normalize_array_udt("_" <> base), do: base
  defp normalize_array_udt(base), do: base

  defp table_name_to_module(table_name) when is_binary(table_name) do
    table_name
    |> singularize()
    |> Macro.camelize()
  end

  defp singularize(word) do
    cond do
      String.ends_with?(word, "ies") ->
        String.replace_suffix(word, "ies", "y")

      String.ends_with?(word, "sses") ->
        String.replace_suffix(word, "sses", "ss")

      String.ends_with?(word, "ses") ->
        String.replace_suffix(word, "ses", "s")

      String.ends_with?(word, "s") and not String.ends_with?(word, "ss") ->
        String.replace_suffix(word, "s", "")

      true ->
        word
    end
  end

  defp validate_pool_connection({:pool, pool_ref}) do
    case Selecto.ConnectionPool.pool_stats(pool_ref) do
      %{error: _} -> {:error, "Connection pool is not available"}
      stats when is_map(stats) -> :ok
    end
  catch
    :exit, _ -> {:error, "Connection pool is not available"}
  end

  defp pool_stats({:pool, pool_ref}) do
    Selecto.ConnectionPool.pool_stats(pool_ref)
  catch
    :exit, _ -> %{error: "Pool manager not available"}
  end

  defp execute_with_pool_pid(pool_pid, query, params, cache_key, opts) do
    query_opts = [timeout: Keyword.get(opts, :timeout, 15_000)] ++ Keyword.take(opts, [:deadline])

    try do
      if cache_key do
        execute_with_prepared_cache(pool_pid, query, params, cache_key, query_opts)
      else
        cached_query(pool_pid, query, params, statement_cache_opts(query, params, query_opts))
      end
    rescue
      e ->
        {:error, safe_exception(e)}
    catch
      :exit, reason ->
        {:error,
         Selecto.Error.connection_error(
           "PostgreSQL connection pool exited",
           Selecto.Error.exit_details(reason)
         )}
    end
  end

  defp execute_with_prepared_cache(pool_pid, query, params, cache_key, query_opts) do
    case Selecto.ConnectionPool.prepared_statement_cached?(pool_pid, cache_key) do
      false ->
        result =
          cached_query(pool_pid, query, params, statement_cache_opts(query, params, query_opts))

        if match?({:ok, _}, result) do
          Selecto.ConnectionPool.mark_prepared_statement(pool_pid, cache_key)
        end

        result

      true ->
        cached_query(pool_pid, query, params, statement_cache_opts(query, params, query_opts))
    end
  end

  defp start_postgrex_connection(postgrex_opts) do
    case Postgrex.start_link(postgrex_opts) do
      {:ok, pool_pid} -> {:ok, pool_pid, true}
      {:error, {:already_started, pool_pid}} -> {:ok, pool_pid, false}
      {:error, reason} -> {:error, reason}
    end
  end

  defp normalize_result(%{rows: rows, columns: columns} = result) do
    rows =
      case rows do
        missing when missing in [nil, false] -> []
        rows when is_list(rows) -> rows
      end

    %{
      rows: rows,
      columns: normalize_columns(columns),
      num_rows: normalize_row_count(Map.get(result, :num_rows, length(rows)))
    }
  end

  @spec normalize_columns(list() | nil | false) :: [String.t()]
  defp normalize_columns(nil), do: []
  defp normalize_columns(false), do: []

  defp normalize_columns(columns) when is_list(columns) do
    if all_binaries?(columns), do: columns, else: Enum.map(columns, &to_string/1)
  end

  defp all_binaries?([]), do: true
  defp all_binaries?([col | rest]) when is_binary(col), do: all_binaries?(rest)
  defp all_binaries?(_), do: false

  defp normalize_row_count(count) when is_integer(count) and count >= 0, do: count

  defp normalize_row_count(_count),
    do: raise(ArgumentError, "PostgreSQL result row count must be a nonnegative integer")

  defp normalize_error_category(code) when code in [:unique_violation, "23505"],
    do: :unique_violation

  # PostgreSQL 18 reports the refusal of a RESTRICT foreign key as 23001
  # (restrict_violation); 17 and older report the same refusal as 23503.
  defp normalize_error_category(code)
       when code in [:foreign_key_violation, "23503", :restrict_violation, "23001"],
       do: :foreign_key_violation

  defp normalize_error_category(code) when code in [:not_null_violation, "23502"],
    do: :not_null_violation

  defp normalize_error_category(code) when code in [:check_violation, "23514"],
    do: :check_violation

  defp normalize_error_category(_code), do: :database_error

  defp enforce_cardinality(%Command{expected_cardinality: expected}, result) do
    affected_rows = Map.get(result, :num_rows, length(Map.get(result, :rows, [])))

    if cardinality_matches?(affected_rows, expected) do
      {:ok, affected_rows}
    else
      {:error,
       Error.new(:cardinality_mismatch, "write affected an unexpected number of rows",
         details: %{expected: expected, actual: affected_rows}
       )}
    end
  end

  defp cardinality_matches?(count, {:exactly, expected}), do: count == expected
  defp cardinality_matches?(count, {:at_most, expected}), do: count <= expected
  defp cardinality_matches?(count, {:at_least, expected}), do: count >= expected

  defp cardinality_matches?(count, {:between, minimum, maximum}),
    do: count >= minimum and count <= maximum

  defp cardinality_matches?(_count, :many), do: true

  defp result_rows(%{rows: []}), do: []

  defp result_rows(%{rows: rows, columns: columns}) do
    Enum.map(rows, fn row -> Enum.zip(columns, row) |> Map.new() end)
  end

  defp with_postgres_transaction({:pool, pool_ref}, opts, fun) do
    case Selecto.ConnectionPool.get_pool_pid(pool_ref) do
      {:ok, pool_pid} -> with_postgres_transaction(pool_pid, opts, fun)
      {:error, reason} -> {:error, write_error(:transaction_failed, reason)}
    end
  end

  defp with_postgres_transaction(connection, opts, fun)
       when is_atom(connection) and not is_nil(connection) do
    if ecto_repo?(connection) do
      with_ecto_transaction(connection, opts, &fun.(&1, opts))
    else
      with_native_postgres_transaction(connection, opts, fun)
    end
  end

  defp with_postgres_transaction(connection, opts, fun)
       when is_pid(connection) do
    with_native_postgres_transaction(connection, opts, fun)
  end

  # A checked-out connection inside the caller's transaction: the write runs
  # under its own savepoint, so a refusal after its DML (a post-image
  # violation) undoes that DML even when the caller ignores the error and
  # commits. An idle checked-out connection gets a
  # managed transaction.
  defp with_postgres_transaction(%DBConnection{} = connection, opts, fun) do
    if DBConnection.status(connection) != :idle do
      with :ok <-
             SelectoDBPostgreSQL.DBContext.admit(
               &guard_statement(connection, &1, &2),
               Keyword.get(opts, :selecto_db_context),
               false,
               connection
             ) do
        run_savepoint_write(connection, opts, fun)
      end
    else
      with_native_postgres_transaction(connection, opts, fun)
    end
  end

  defp with_postgres_transaction(connection, _opts, _fun) do
    {:error, write_error(:transaction_failed, {:invalid_connection, connection})}
  end

  defp run_savepoint_write(connection, opts, fun) do
    case with_savepoint(&Postgrex.query(connection, &1, []), fn -> fun.(connection, opts) end) do
      {:error, %WriteParameter.StaleStatement{mode: mode, error: pg_error}} ->
        if Keyword.get(opts, :selecto_retry_stale_write, false) do
          retry_opts = retry_stale_opts(opts, mode)

          with_savepoint(&Postgrex.query(connection, &1, []), fn ->
            fun.(connection, retry_opts)
          end)
        else
          {:error, write_error(:execution_failed, pg_error)}
        end

      result ->
        result
    end
  end

  # a refused statement that cannot be rolled back. PostgreSQL has
  # aborted the transaction holding it, or it is out of reach; the session
  # cannot be trusted either way, and the refusal says so.
  defp broken_connection do
    Error.new(
      :query_enforcement,
      "PostgreSQL could not undo a refused statement: the connection is broken",
      details: %{
        code: :query_rule_not_evaluable,
        reason: :connection_broken,
        adapter: :postgresql
      }
    )
  end

  # The first error stands: a deadlock keeps its SQLSTATE. It says the
  # connection is broken too, and a refusal that had no error of its own is
  # that alone.
  defp broken({:error, %Error{details: details} = error}) do
    {:error, %{error | details: Map.put(details || %{}, :connection_broken, true)}}
  end

  defp broken(_error), do: {:error, broken_connection()}

  defp unowned_transaction do
    Error.new(
      :query_enforcement,
      "PostgreSQL write refused: this connection is in a transaction Selecto did not open and " <>
        "the caller does not hold; use DBConnection.run/3 and pass its connection",
      details: %{
        code: :query_rule_not_evaluable,
        reason: :unowned_transaction,
        adapter: :postgresql
      }
    )
  end

  @doc false
  # a write reported failed must not stay in the host's transaction. A
  # failed RELEASE goes back to the savepoint like any other failed write; if
  # that fails too, the transaction is marked broken.
  def with_savepoint(query, fun) do
    name = "selecto_write_#{Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)}"

    case query.("SAVEPOINT #{name}") do
      {:ok, _} ->
        result =
          try do
            fun.()
          rescue
            exception ->
              {:error, write_error(:transaction_failed, exception)}
          end

        case result do
          {:ok, _} = ok ->
            release_savepoint(query, name, ok)

          error ->
            undo_savepoint(query, name, error)
        end

      {:error, reason} ->
        {:error, write_error(:transaction_failed, reason)}
    end
  end

  defp release_savepoint(query, name, result) do
    case query.("RELEASE SAVEPOINT #{name}") do
      {:ok, _} ->
        result

      {:error, reason} ->
        undo_savepoint(query, name, {:error, write_error(:transaction_failed, reason)})
    end
  end

  defp undo_savepoint(query, name, error, attempts \\ 20) do
    with {:ok, _} <- query.("ROLLBACK TO SAVEPOINT #{name}"),
         {:ok, _} <- query.("RELEASE SAVEPOINT #{name}") do
      error
    else
      {:error, %Postgrex.Error{postgres: %{code: :query_canceled}}} when attempts > 1 ->
        undo_savepoint(query, name, error, attempts - 1)

      {:error, %Postgrex.Error{postgres: %{pg_code: "3B001"}}} ->
        error

      _failed ->
        broken(error)
    end
  end

  defp with_native_postgres_transaction(%DBConnection{} = connection, opts, fun) do
    case postgres_transaction(connection, opts, fun) do
      {:ok, results} ->
        {:ok, results}

      {:error, %Error{} = error} ->
        {:error, error}

      {:error, %Selecto.Error{} = error} ->
        {:error, error}

      {:error, %WriteParameter.StaleStatement{error: pg_error}} ->
        {:error, write_error(:execution_failed, pg_error)}

      {:error, reason} ->
        {:error, write_error(:transaction_failed, reason)}
    end
  end

  # Checked out first, so the status decides. A pool hands out any of its
  # connections, so a transaction found here is not provably the caller's:
  # joining could lose an acknowledged write, and a managed transaction would
  # disconnect it. It refuses; a host in its own transaction passes the
  # connection from DBConnection.run/3, which joins under a savepoint.
  defp with_native_postgres_transaction(connection, opts, fun) do
    if valid_postgrex_connection?(connection) do
      DBConnection.run(
        connection,
        fn checked_out ->
          with_idle_postgres_transaction(checked_out, opts, fun)
        end,
        Keyword.take(opts, [:timeout, :deadline, :queue_target, :queue_interval])
      )
    else
      {:error, write_error(:transaction_failed, {:invalid_connection, connection})}
    end
  catch
    :exit, reason -> {:error, write_error(:transaction_failed, {:connection_exit, reason})}
  end

  defp with_idle_postgres_transaction(connection, opts, fun) do
    if DBConnection.status(connection) == :idle,
      do: with_postgres_transaction(connection, opts, fun),
      else: {:error, unowned_transaction()}
  end

  defp with_ecto_transaction(repo, opts, fun) do
    Selecto.Telemetry.span_for(
      [:selecto_db_postgresql, :telemetry, :transaction],
      %{adapter: :postgresql},
      fn -> do_with_ecto_transaction(repo, opts, fun) end
    )
  end

  defp do_with_ecto_transaction(repo, opts, fun) do
    transaction_opts = Keyword.take(opts, [:timeout, :log])
    # Only a transaction this call opens can be set READ COMMITTED; inside
    # the host's own transaction the guarded-write check decides.
    # One checkout around the decision and the work: under a shared Sandbox
    # another process's statements would otherwise land inside the savepoint.
    transaction_result =
      if module_exports?(repo, :checkout, 1) do
        repo.checkout(
          fn ->
            context_ecto_transaction(
              repo,
              opts,
              transaction_opts,
              fun,
              ecto_in_transaction?(repo)
            )
          end,
          Keyword.take(opts, [:timeout])
        )
      else
        context_ecto_transaction(
          repo,
          opts,
          transaction_opts,
          fun,
          module_exports?(repo, :in_transaction?, 0) and repo.in_transaction?()
        )
      end

    case transaction_result do
      {:ok, results} -> {:ok, results}
      {:error, %Error{} = error} -> {:error, error}
      {:error, %Selecto.Error{} = error} -> {:error, error}
      {:error, reason} -> {:error, write_error(:transaction_failed, reason)}
    end
  rescue
    exception ->
      {:error, write_error(:transaction_failed, exception)}
  end

  defp context_ecto_transaction(repo, opts, transaction_opts, fun, caller_owned?) do
    admission = fn own? ->
      SelectoDBPostgreSQL.DBContext.admit(
        &execute_ecto_guard(repo, &1, &2, []),
        Keyword.get(opts, :selecto_db_context),
        own?,
        ecto_connection(repo)
      )
    end

    if caller_owned? do
      # The checkout serializes the probe and verification with the savepoint.
      with :ok <- admission.(false),
           do: join_or_open_ecto_transaction(repo, transaction_opts, fun, true)
    else
      own_fun = fn connection -> with :ok <- admission.(true), do: fun.(connection) end
      join_or_open_ecto_transaction(repo, transaction_opts, own_fun, false)
    end
  end

  defp join_or_open_ecto_transaction(repo, transaction_opts, fun, in_transaction?) do
    if in_transaction?,
      do: with_savepoint(&safe_ecto_query(repo, &1), fn -> fun.(repo) end),
      else: managed_ecto_transaction(repo, transaction_opts, fun)
  end

  defp managed_ecto_transaction(repo, transaction_opts, fun) do
    driver_commit(fn ended ->
      repo.transaction(
        fn ->
          with {:error, reason} <- safe_ecto_query(repo, @read_committed) do
            repo.rollback(write_error(:transaction_failed, reason))
          end

          repo |> ecto_transaction_result(fun) |> tap(ended)
        end,
        transaction_opts
      )
    end)
  rescue
    exception ->
      {:error,
       write_error(
         :transaction_failed,
         {:transaction_exception, exception.__struct__, Exception.message(exception)}
       )}
  catch
    :exit, reason -> {:error, write_error(:transaction_failed, {:connection_exit, reason})}
  end

  defp safe_ecto_query(repo, sql) do
    query = Function.capture(ecto_sql_module(), :query, 4)
    query.(repo, sql, [], sandbox_subtransaction: false)
  rescue
    exception -> {:error, exception}
  end

  defp ecto_transaction_result(repo, fun) do
    case fun.(repo) do
      {:ok, results} -> results
      {:error, error} -> repo.rollback(error)
    end
  end

  # The driver knows the type that each parameter has in the database, and refuses
  # a value of another before the statement runs, as Jason and Protocol do for one
  # that JSON has no form for. The message holds the value.
  defp write_error(_type, {:query_exception, exception, _message})
       when exception in [DBConnection.EncodeError, Jason.EncodeError, Protocol.UndefinedError] do
    Error.new(:invalid_value, "a value is not one of its column's type",
      details: %{adapter: :postgresql}
    )
  end

  defp write_error(type, %Postgrex.Error{} = reason) do
    write_error(type, reason, nil)
  end

  defp write_error(type, reason) do
    Error.adapter_failure(type, :postgresql, reason, "PostgreSQL write failed")
  end

  defp write_error(type, reason, _command) when not is_struct(reason, Postgrex.Error),
    do: write_error(type, reason)

  defp write_error(type, %Postgrex.Error{} = reason, command) do
    native = Map.get(reason, :postgres) || %{}
    category = normalize_error_category(Map.get(native, :code) || Map.get(native, :pg_code))

    if category in [
         :unique_violation,
         :foreign_key_violation,
         :not_null_violation,
         :check_violation
       ] do
      details = %{
        adapter: :postgresql,
        write_stage: type,
        category: category,
        constraint: Map.get(native, :constraint),
        column: Map.get(native, :column),
        columns:
          if(category == :unique_violation,
            do: unique_key_columns(Map.get(native, :detail))
          ),
        table: Map.get(native, :table),
        # The schema of `table`, as the server reports it. A table of that
        # name in another schema is another relation.
        schema: Map.get(native, :schema),
        # Whether the statement itself raised the error: the server attaches
        # a CONTEXT to an error raised inside a function, a trigger or a
        # remote command the statement called, and none to the statement's
        # own. Only the presence of the CONTEXT is read, never its text.
        direct?: is_nil(Map.get(native, :where)),
        recoverable?: true
      }

      details =
        case matching_native_constraint(command, category, details.constraint) do
          nil -> details
          native -> Map.put(details, :binding_id, native.binding_id)
        end

      Error.new(:native_constraint_violation, "PostgreSQL constraint rejected write",
        details: details
      )
    else
      failure = Error.adapter_failure(type, :postgresql, reason, "PostgreSQL write failed")

      case Map.get(native, :pg_code) do
        # Text that the server's encoding or a JSON value cannot hold.
        code when code in ["22021", "22P05"] ->
          Error.new(:invalid_value, "a value holds text that PostgreSQL cannot store",
            details: %{adapter: :postgresql, sqlstate: code}
          )

        code when is_binary(code) ->
          %{failure | details: Map.put(failure.details, :sqlstate, code)}

        _none ->
          failure
      end
    end
  end

  @doc false
  # The columns of a violated unique key, in key order, from the server's
  # DETAIL ("Key (a, b)=(1, 2) already exists."), or nil.
  #
  # The server writes the key's column list first and the conflicting values
  # after it, and it does not escape the values. The list is therefore read
  # from the start of the text only, one name at a time, up to the first
  # ")=(" that follows a complete name: nothing in the values can add, remove
  # or rename a column. A name is bare (lower-case letters, digits and
  # underscores, as the server writes a name it does not quote) or
  # double-quoted with "" for a quote, and names are separated by ", ".
  # Anything else yields nil instead of a guess: an expression key
  # ("lower(name)", "(a + b)"), a DETAIL in another language, and no DETAIL
  # at all (the server sends none when row-level security applies to the
  # connected role or the role may not read every key column).
  @spec unique_key_columns(term()) :: [String.t()] | nil
  def unique_key_columns("Key (" <> rest), do: key_columns(rest, [])
  def unique_key_columns(_detail), do: nil

  defp key_columns(rest, columns) do
    case unique_key_column(rest) do
      {:ok, column, ", " <> rest} -> key_columns(rest, [column | columns])
      {:ok, column, ")=(" <> _values} -> Enum.reverse([column | columns])
      _ -> nil
    end
  end

  defp unique_key_column(<<?", rest::binary>>), do: quoted_key_column(rest, [])

  defp unique_key_column(rest) do
    case Regex.run(~r/\A[a-z_][a-z0-9_]*/, rest) do
      [column] ->
        {:ok, column, binary_part(rest, byte_size(column), byte_size(rest) - byte_size(column))}

      nil ->
        :error
    end
  end

  defp quoted_key_column(<<?", ?", rest::binary>>, acc), do: quoted_key_column(rest, [acc, ?"])

  defp quoted_key_column(<<?", rest::binary>>, acc) when acc != [],
    do: {:ok, IO.iodata_to_binary(acc), rest}

  defp quoted_key_column(<<char::utf8, rest::binary>>, acc) when char != ?",
    do: quoted_key_column(rest, [acc, <<char::utf8>>])

  defp quoted_key_column(_rest, _acc), do: :error

  defp matching_native_constraint(%Command{native_constraints: constraints}, category, constraint)
       when is_list(constraints) and is_binary(constraint) do
    Enum.find(constraints, fn native ->
      native.adapter == "postgresql" and native.constraint == constraint and
        native.category == category
    end)
  end

  defp matching_native_constraint(_command, _category, _constraint), do: nil

  defp postgres_transaction(connection, opts, fun) do
    Selecto.Telemetry.span_for(
      [:selecto_db_postgresql, :telemetry, :transaction],
      %{adapter: :postgresql},
      fn ->
        run_postgres_transaction_attempt(connection, opts, fun)
      end
    )
  end

  defp run_postgres_transaction_attempt(connection, opts, fun) do
    tx_opts =
      opts
      |> Keyword.delete(:selecto_retry_stale_write)
      |> Keyword.delete(:selecto_force_prepare_write)

    result =
      if is_nil(Keyword.get(opts, :committed_effect_sink)),
        do: do_postgres_transaction(connection, tx_opts, &fun.(&1, opts)),
        else: driver_postgres_transaction(connection, tx_opts, &fun.(&1, opts))

    case result do
      {:error, %WriteParameter.StaleStatement{mode: mode}} ->
        if Keyword.get(opts, :selecto_retry_stale_write, false) do
          retry_opts = retry_stale_opts(opts, mode)
          run_postgres_transaction_attempt(connection, retry_opts, fun)
        else
          result
        end

      other ->
        other
    end
  end

  defp retry_stale_opts(opts, :unnamed) do
    opts
    |> Keyword.put(:selecto_retry_stale_write, false)
    |> Keyword.put(:prepared, false)
  end

  defp retry_stale_opts(opts, _prepare) do
    opts
    |> Keyword.put(:selecto_retry_stale_write, false)
    |> Keyword.put(:selecto_force_prepare_write, true)
  end

  # A sink receives a public transaction handle and can nest the driver's
  # transaction API. Keep DBConnection's transaction-mode bookkeeping for that
  # callback; a raw BEGIN handle would disconnect on a nested transaction.
  defp driver_postgres_transaction(connection, opts, fun) do
    driver_commit(fn ended ->
      Postgrex.transaction(
        connection,
        fn transaction_connection ->
          Postgrex.query!(transaction_connection, @read_committed, [])

          result =
            with :ok <-
                   SelectoDBPostgreSQL.DBContext.admit(
                     &guard_statement(transaction_connection, &1, &2),
                     Keyword.get(opts, :selecto_db_context),
                     true,
                     transaction_connection
                   ),
                 do: fun.(transaction_connection)

          case result do
            {:ok, results} -> tap(results, ended)
            {:error, error} -> Postgrex.rollback(transaction_connection, error)
          end
        end,
        opts
      )
    end)
  rescue
    exception ->
      {:error, {:transaction_exception, exception.__struct__, Exception.message(exception)}}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  # A transaction whose COMMIT the driver sends when the callback returns. The callback
  # calls `ended` last, so what the driver raises after that is the COMMIT's failure.
  defp driver_commit(transact) do
    ref = make_ref()

    try do
      transact.(fn _result -> Process.put(ref, true) end)
    catch
      kind, reason when kind in [:error, :exit] ->
        if Process.get(ref),
          do: {:error, commit_error(reason)},
          else: :erlang.raise(kind, reason, __STACKTRACE__)
    after
      Process.delete(ref)
    end
  end

  # Postgrex.transaction/3 hardcodes bare BEGIN. These controls stay on the
  # already checked-out connection, with the same ownership decision above.
  # Combining isolation into BEGIN avoids a separate SET without trusting the
  # host's default_transaction_isolation or changing host-owned transactions.
  defp do_postgres_transaction(connection, opts, fun) do
    with {:ok, _} <- write_control(connection, "BEGIN ISOLATION LEVEL READ COMMITTED", opts) do
      try do
        result =
          with :ok <-
                 SelectoDBPostgreSQL.DBContext.admit(
                   &guard_statement(connection, &1, &2),
                   Keyword.get(opts, :selecto_db_context),
                   true,
                   connection
                 ),
               do: fun.(connection)

        finish_owned_write(connection, opts, result)
      rescue
        exception ->
          rollback_owned_write(connection, opts, {:error, exception})
      catch
        :exit, reason ->
          rollback_owned_write(connection, opts, {:error, {:connection_exit, reason}})

        kind, reason ->
          rollback_owned_write(connection, opts, {:error, {kind, reason}})
      end
    end
  end

  defp finish_owned_write(connection, opts, {:ok, _} = result) do
    if DBConnection.status(connection) == :transaction do
      case write_control(connection, "COMMIT", opts) do
        {:ok, %{command: :commit}} -> result
        {:ok, _other} -> broken({:error, write_error(:transaction_failed, :not_committed)})
        {:error, reason} -> failed_commit(connection, opts, commit_error(reason))
      end
    else
      rollback_owned_write(connection, opts, {:error, :transaction_ended})
    end
  end

  defp finish_owned_write(connection, opts, result),
    do: rollback_owned_write(connection, opts, result)

  # An unknown outcome is not rolled back, and nothing else runs on its connection.
  defp failed_commit(connection, _opts, %Error{type: :transaction_outcome_unknown} = unknown) do
    close(connection)
    {:error, unknown}
  end

  defp failed_commit(connection, opts, refusal) do
    rollback_owned_write(connection, opts, {:error, write_error(:transaction_failed, refusal)})
  end

  # The server's refusal as the driver gives it, or that the outcome is unknown.
  defp commit_error(reason) do
    if commit_refused?(reason), do: reason, else: Error.transaction_outcome_unknown()
  end

  @doc false
  # Whether the server refused a COMMIT, so that nothing was saved. A FATAL error ends
  # the session and does not say so. Postgrex gives the severity in the server's language
  # (lc_messages), so a word other than ERROR counts as FATAL, except with a class that
  # never ends a session: 23, 40 and P0 (RAISE).
  def commit_refused?(%Postgrex.Error{postgres: %{} = native} = error) do
    normalized = normalize_error(error)
    sqlstate = to_string(normalized.details[:sqlstate])

    (Map.get(native, :severity, "ERROR") == "ERROR" or
       String.starts_with?(sqlstate, ["23", "40", "P0"])) and
      Selecto.Transaction.commit_refused?(normalized)
  end

  def commit_refused?(_reason), do: false

  defp close(%DBConnection{pool_ref: pool_ref} = connection) do
    if DBConnection.status(connection) != :error do
      reason = DBConnection.ConnectionError.exception("COMMIT got no answer")
      _ = DBConnection.Holder.disconnect(pool_ref, reason)
    end

    :ok
  end

  defp rollback_owned_write(connection, opts, result, attempts \\ 20) do
    case write_control(connection, "ROLLBACK", opts) do
      {:ok, %{command: :rollback}} ->
        result

      {:error, %Postgrex.Error{postgres: %{code: :query_canceled}}} when attempts > 1 ->
        rollback_owned_write(connection, opts, result, attempts - 1)

      _failed ->
        broken(result)
    end
  end

  defp write_control(connection, sql, opts)
       when sql in ["BEGIN ISOLATION LEVEL READ COMMITTED", "COMMIT", "ROLLBACK"] do
    # Driver-level transaction controls, like Postgrex.transaction/3's own
    # handle_begin/commit/rollback calls. Business statements still run through
    # Postgrex.query/4 and retain their actual native receipts.
    case DBConnection.execute(connection, %Postgrex.TextQuery{statement: sql}, [], unnamed(opts)) do
      {:ok, _query, result} -> {:ok, result}
      {:error, _} = error -> error
    end
  rescue
    exception -> {:error, {:transaction_exception, exception.__struct__}}
  catch
    :exit, reason -> {:error, {:connection_exit, reason}}
  end

  defp resolve_stream_pool_connection(pool_ref) when is_pid(pool_ref) do
    if Process.alive?(pool_ref),
      do: {:ok, pool_ref},
      else: {:error, %{stream_context: :pool, pool_ref: inspect(pool_ref)}}
  end

  defp resolve_stream_pool_connection(pool_ref) when is_atom(pool_ref) and not is_nil(pool_ref) do
    if valid_named_connection?(pool_ref),
      do: {:ok, pool_ref},
      else: {:error, %{stream_context: :pool, pool_ref: inspect(pool_ref)}}
  end

  defp resolve_stream_pool_connection(%{pool: pool_conn})
       when is_pid(pool_conn) or is_atom(pool_conn) do
    resolve_stream_pool_connection(pool_conn)
  end

  defp resolve_stream_pool_connection(pool_ref) do
    {:error, %{stream_context: :pool, pool_ref: inspect(pool_ref)}}
  end

  # A stream runs in a transaction of its own, on its producer's process. On
  # a connection already in the host's transaction that would disconnect it
  # and the host's next statement would autocommit: it refuses.
  defp own_stream_transaction(conn, timeout, fun) do
    DBConnection.run(
      conn,
      fn checked_out ->
        if DBConnection.status(checked_out) == :idle,
          do: Postgrex.transaction(checked_out, fun, timeout: timeout),
          else: {:error, stream_in_transaction()}
      end,
      timeout: timeout
    )
  end

  defp stream_in_transaction do
    %Selecto.Error{
      type: :query_enforcement,
      message: "PostgreSQL cannot stream inside the host's transaction on this connection",
      details: %{
        code: :query_rule_not_evaluable,
        reason: :stream_in_transaction,
        adapter: :postgresql
      }
    }
  end

  # A stream opens lazily, on the process that enumerates it. A refusal does
  # not wait for that: a connection in the host's transaction, or a session
  # that is not UTF8, is refused at the call.
  defp stream_refusal(connection) do
    with_checkout(connection, fn guard, in_transaction? ->
      if in_transaction? do
        {:error, stream_in_transaction()}
      else
        stream_session_encoding(guard)
      end
    end)
  end

  defp stream_session_encoding(guard) do
    case guard.("SELECT " <> @encoding_column, []) do
      {:ok, %{rows: [[encoding]]}} -> utf8(encoding)
      {:error, _} = error -> error
      _unreadable -> {:error, read_refusal(session_unreadable())}
    end
  end

  defp produce_postgrex_chunks(conn, query, params, opts, stream_timeout, max_rows, send_chunk) do
    # A Selecto read streams in a transaction of its own, opened as a
    # framed read is (open_read/3): READ ONLY unless it locks rows, and
    # client_encoding checked on the connection the stream got. The
    # transaction ends with the stream.
    read? = Keyword.get(opts, :selecto_read_stream) == true

    read_only? =
      Keyword.get(opts, :selecto_read_kind) != :generated or read_only?(query)

    own_stream_transaction(conn, stream_timeout, fn tx_conn ->
      if read? do
        open_stream_read(tx_conn, read_only?, opts)
      end

      try do
        tx_conn
        |> Postgrex.stream(query, params, max_rows: max_rows)
        |> Enum.each(fn %Postgrex.Result{rows: rows, columns: columns} ->
          send_chunk.(rows, columns)
        end)

        if read?, do: Postgrex.rollback(tx_conn, :selecto_read_complete)
      rescue
        error in Postgrex.Error ->
          if match?(%{postgres: %{code: :read_only_sql_transaction}}, error),
            do: Postgrex.rollback(tx_conn, read_refusal(read_wrote())),
            else: reraise(error, __STACKTRACE__)
      end
    end)
  end

  defp open_stream_read(connection, read_only?, opts) do
    guard = &guard_statement(connection, &1, &2)
    plan = %{parameters: fn -> Postgrex.parameters(connection) end}

    with :ok <- session_encoding(guard, plan),
         {:ok, _} <-
           guard.(
             control(
               if(read_only?, do: "SET TRANSACTION READ ONLY", else: "SET TRANSACTION READ WRITE")
             ),
             []
           ),
         :ok <-
           SelectoDBPostgreSQL.DBContext.admit(
             guard,
             Keyword.get(opts, :selecto_db_context),
             true,
             connection
           ) do
      :ok
    else
      {:error, reason} -> Postgrex.rollback(connection, reason)
    end
  end

  defp build_postgrex_cursor_stream(conn, query, params, opts) do
    query = normalize_query(query)
    max_rows = Keyword.get(opts, :max_rows, 500)
    stream_timeout = Keyword.get(opts, :stream_timeout, 30_000)
    receive_timeout = Keyword.get(opts, :receive_timeout, 60_000)
    queue_timeout = Keyword.get(opts, :queue_timeout, 100)
    batches? = stream_batches?(opts)

    producer =
      Keyword.get(opts, :stream_producer, fn send_chunk ->
        produce_postgrex_chunks(conn, query, params, opts, stream_timeout, max_rows, send_chunk)
      end)

    Stream.resource(
      fn ->
        parent = self()
        ref = make_ref()

        task =
          Selecto.TaskSupervisor.async(fn ->
            run_stream_producer(parent, ref, producer)
          end)

        %{task: task, ref: ref, monitor_ref: task.ref, awaiting_ack?: false}
      end,
      fn state ->
        state = acknowledge_stream_chunk(state)
        ref = state.ref
        monitor_ref = state.monitor_ref

        receive do
          {^ref, {:chunk, rows, columns}} ->
            {cursor_items(rows, columns || [], batches?), %{state | awaiting_ack?: true}}

          {^ref, {:done, {:error, :selecto_read_complete}}} ->
            {:halt, state}

          {^ref, {:done, {:ok, _}}} ->
            {:halt, state}

          {^ref, {:done, {:error, %Selecto.Error{} = refusal}}} ->
            raise Selecto.Error, refusal

          # A failure once the stream is returned raises typed: the error
          # the non-stream path returns for it (Selecto.Error.stream_failure/2).
          {^ref, {:done, {:error, reason}}} ->
            Selecto.Error.raise_stream_failure!(__MODULE__, reason)

          {^ref, {:producer_failed, reason}} ->
            Selecto.Error.raise_stream_failure!(__MODULE__, reason)

          {^monitor_ref, _reply} ->
            {:halt, state}

          {:DOWN, ^monitor_ref, :process, _pid, :normal} ->
            {:halt, state}

          {:DOWN, ^monitor_ref, :process, _pid, reason} ->
            Selecto.Error.raise_stream_failure!(__MODULE__, {:connection_exit, reason})
        after
          receive_timeout ->
            raise Selecto.Error,
                  Selecto.Error.timeout_error(
                    "Timed out waiting for streamed rows after #{receive_timeout}ms",
                    %{adapter: :postgresql}
                  )
        end
      end,
      fn state ->
        stop_stream_producer(state, queue_timeout)
      end
    )
  end

  # The elements of one portal fetch: each row as `{row, columns}`, or, for
  # Selecto.stream_batches/2 (`supports?(:stream_batches)`), the fetch as one
  # `{rows, columns}` batch; an empty fetch is no batch.
  defp cursor_items(rows, columns, false), do: Enum.map(rows, &{&1, columns})
  defp cursor_items([], _columns, true), do: []
  defp cursor_items(rows, columns, true), do: [{rows, columns}]

  defp stream_batches?(opts), do: Keyword.get(opts, :selecto_stream_batches) == true

  defp run_stream_producer(parent, ref, producer) do
    parent_monitor_ref = Process.monitor(parent)

    tx_result =
      try do
        producer.(fn rows, columns ->
          send(parent, {ref, {:chunk, rows, columns}})
          await_stream_ack(parent, parent_monitor_ref, ref)
        end)
      rescue
        # The raw failure, as the non-stream path returns it: the server's
        # error itself, any other exception by its module (normalize_error/1).
        error in Postgrex.Error ->
          {:producer_failed, error}

        exception ->
          {:producer_failed,
           {:query_exception, exception.__struct__, Exception.message(exception)}}
      catch
        :throw, {:selecto_stream_cancelled, ^ref} ->
          {:consumer_cancelled, ref}

        :exit, reason ->
          {:producer_failed, {:connection_exit, reason}}

        kind, reason ->
          {:producer_failed, {kind, reason}}
      after
        Process.demonitor(parent_monitor_ref, [:flush])
      end

    case tx_result do
      {:consumer_cancelled, ^ref} -> :ok
      {:producer_failed, reason} -> send(parent, {ref, {:producer_failed, reason}})
      result -> send(parent, {ref, {:done, result}})
    end
  end

  defp await_stream_ack(parent, parent_monitor_ref, ref) do
    receive do
      {^ref, :ack} ->
        :ok

      {^ref, :cancel} ->
        throw({:selecto_stream_cancelled, ref})

      {:DOWN, ^parent_monitor_ref, :process, ^parent, _reason} ->
        throw({:selecto_stream_cancelled, ref})
    end
  end

  defp acknowledge_stream_chunk(%{awaiting_ack?: false} = state), do: state

  defp acknowledge_stream_chunk(%{task: task, ref: ref, awaiting_ack?: true} = state) do
    send(task.pid, {ref, :ack})
    %{state | awaiting_ack?: false}
  end

  defp stop_stream_producer(state, queue_timeout) do
    send(state.task.pid, {state.ref, :cancel})
    # Give the cancellation handshake time to unwind the cursor transaction.
    # Task.shutdown/2 sends an exit immediately and can discard the DB session
    # before Postgrex has rolled back and returned it to the pool.
    _result = Task.yield(state.task, queue_timeout) || Task.shutdown(state.task, :brutal_kill)
    Process.demonitor(state.monitor_ref, [:flush])
    drain_stream_messages(state.ref)
  end

  defp drain_stream_messages(ref) do
    receive do
      {^ref, _message} -> drain_stream_messages(ref)
    after
      0 -> :ok
    end
  end

  defp fetch_server_version_major({:pool, pool_ref}) do
    case resolve_live_pool_pid(pool_ref) do
      {:ok, pool_pid} -> postgrex_server_version_major(pool_pid)
      {:error, _reason} -> query_pool_server_version_major(pool_ref)
    end
  end

  defp fetch_server_version_major(connection) when is_atom(connection) do
    cond do
      ecto_repo?(connection) ->
        with {:ok, result} <-
               execute_ecto_query(
                 connection,
                 @server_version_num_query,
                 [],
                 call_limit(connection)
               ),
             do: extract_server_version_major(result)

      function_exported?(connection, :query, 2) ->
        case connection.query(@server_version_num_query, []) do
          {:ok, result} -> extract_server_version_major(result)
          {:error, _reason} = error -> error
          _other -> {:error, :invalid_query_result}
        end

      is_pid(Process.whereis(connection)) ->
        postgrex_server_version_major(connection)

      true ->
        {:error, :unsupported_connection}
    end
  end

  defp fetch_server_version_major(connection) when is_pid(connection) do
    postgrex_server_version_major(connection)
  end

  defp fetch_server_version_major(connection) when is_list(connection) do
    case Postgrex.start_link(Keyword.put_new(connection, :supervisor, false)) do
      {:ok, pid} ->
        result = postgrex_server_version_major(pid)
        GenServer.stop(pid)
        result

      {:error, _reason} = error ->
        error
    end
  end

  defp fetch_server_version_major(%DBConnection{} = connection) do
    postgrex_server_version_major(connection)
  end

  defp fetch_server_version_major(connection) when is_map(connection) do
    connection
    |> Map.to_list()
    |> fetch_server_version_major()
  end

  defp fetch_server_version_major(_connection), do: {:error, :unsupported_connection}

  defp query_pool_server_version_major(pool_ref) do
    opts = [prepared: false] ++ call_limit({:pool, pool_ref})

    case Selecto.ConnectionPool.execute(pool_ref, @server_version_num_query, [], opts) do
      {:ok, result} -> extract_server_version_major(result)
      {:error, _reason} = error -> error
    end
  catch
    :exit, _reason -> {:error, :pool_unavailable}
  end

  # A connection that cannot be checked out fails here as the query would, so
  # it is not retried; only a missing or unrecognised `server_version` falls
  # back to asking the server.
  defp postgrex_server_version_major(connection) do
    case cached_server_version_major(connection) do
      {:ok, major} -> {:ok, major}
      :unknown -> query_postgrex_server_version_major(connection)
      {:error, _reason} = error -> error
    end
  end

  defp cached_server_version_major(connection) do
    Process.get({__MODULE__, :server_version, connection}) ||
      connection_server_version_major(connection)
  end

  defp connection_server_version_major(connection) do
    connection
    |> Postgrex.parameters(call_limit(connection))
    |> Map.get("server_version")
    |> parse_server_version_major()
  rescue
    exception in Postgrex.Error ->
      if exception.message == "parameters not available", do: :unknown, else: {:error, exception}

    exception ->
      {:error, exception}
  catch
    :exit, _reason -> {:error, :query_failed}
  end

  # `server_version` is `<major>.<minor>` from PostgreSQL 10 (`<major>devel`,
  # `<major>beta1` and the like before release, often followed by a
  # distribution suffix) and `9.<minor>.<patch>` before it, so its leading
  # integer is `server_version_num` divided by 10,000.
  @doc false
  def parse_server_version_major(version) when is_binary(version) do
    case Integer.parse(version) do
      {major, _rest} when major > 0 -> {:ok, major}
      _ -> :unknown
    end
  end

  def parse_server_version_major(_version), do: :unknown

  defp query_postgrex_server_version_major(connection) do
    case Postgrex.query(connection, @server_version_num_query, [], call_limit(connection)) do
      {:ok, result} -> extract_server_version_major(result)
      {:error, _reason} = error -> error
    end
  rescue
    _ -> {:error, :query_failed}
  end

  defp extract_server_version_major(result) do
    case extract_server_version_num(result) do
      {:ok, version_num} -> {:ok, div(version_num, 10_000)}
      {:error, _reason} = error -> error
    end
  end

  defp extract_server_version_num(%{rows: [[value | _] | _]}) do
    parse_server_version_num(value)
  end

  defp extract_server_version_num(_result), do: {:error, :missing_server_version_num}

  defp parse_server_version_num(value) when is_integer(value) and value > 0, do: {:ok, value}

  defp parse_server_version_num(value) when is_binary(value) do
    case Integer.parse(value) do
      {parsed, ""} when parsed > 0 -> {:ok, parsed}
      _ -> {:error, :invalid_server_version_num}
    end
  end

  defp parse_server_version_num(_value), do: {:error, :invalid_server_version_num}
end
