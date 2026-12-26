defmodule SelectoDBPostgreSQL.WriteParameter do
  @moduledoc false
  alias Selecto.Write.Error

  # Only internal execution uses these markers; previews keep ordinary values.
  # When statement caching is enabled on a checked-out Postgrex connection,
  # parameter OIDs and type metadata are read from Postgrex's per-connection
  # statement cache (re-describing on cache miss, DDL/invalidation, or a
  # cached-plan UUID refusal). Otherwise a fresh unnamed description is used.
  @enforce_keys [:field, :value]
  defstruct [:field, :value]

  defmodule StaleStatement do
    @moduledoc false
    @enforce_keys [:error, :mode]
    defstruct [:error, :mode]
  end

  @uuid ~r/\A[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\z/

  def marked?([]), do: false
  def marked?([%__MODULE__{} | _rest]), do: true
  def marked?([_ | rest]), do: marked?(rest)
  def marked?(params), do: Enum.any?(params, &is_struct(&1, __MODULE__))

  def query(connection, statement, params, opts) do
    case Keyword.get(opts, :cache_statement) do
      name when is_binary(name) and name != "" ->
        cached_query(connection, name, statement, params, opts)

      _unnamed ->
        unnamed_query(connection, statement, params, strip_internal_opts(opts))
    end
  end

  def stale_error_mode(%Postgrex.Error{postgres: %{pg_code: code} = postgres}) do
    case code do
      "26000" ->
        :prepare

      "0A000" ->
        if postgres[:message] == "cached plan must not change result type",
          do: :prepare,
          else: :stands

      "42804" ->
        :prepare

      "42883" ->
        :prepare

      "42P01" ->
        :prepare

      "42703" ->
        :prepare

      "42P05" ->
        :unnamed

      _other ->
        :stands
    end
  end

  def stale_error_mode(_error), do: :stands

  defp cached_query(connection, name, statement, params, opts) do
    force_prepare? = Keyword.get(opts, :selecto_force_prepare_write, false)
    retry_stale? = Keyword.get(opts, :selecto_retry_stale_write, false)
    postgrex_opts = strip_internal_opts(opts)

    case protocol_cache(connection) do
      {:ok, queries, protocol_types} ->
        if force_prepare? do
          prepare_and_query(
            connection,
            queries,
            name,
            statement,
            params,
            postgrex_opts,
            retry_stale?
          )
        else
          case lookup_cached_query(queries, name, statement, protocol_types) do
            {:ok, param_oids, types} ->
              execute_cached(
                connection,
                queries,
                name,
                statement,
                params,
                param_oids,
                types,
                postgrex_opts,
                retry_stale?
              )

            :miss ->
              prepare_and_query(
                connection,
                queries,
                name,
                statement,
                params,
                postgrex_opts,
                retry_stale?
              )
          end
        end

      _unavailable_or_unnamed ->
        unnamed_query(connection, statement, params, postgrex_opts)
    end
  end

  defp execute_cached(
         connection,
         queries,
         name,
         statement,
         params,
         param_oids,
         types,
         postgrex_opts,
         retry_stale?
       ) do
    case bind(params, param_oids, types) do
      {:ok, values} ->
        case Postgrex.query(connection, statement, values, postgrex_opts) do
          {:ok, _result} = ok ->
            ok

          {:error, %Postgrex.Error{} = pg_error} = error ->
            handle_cached_error(
              connection,
              queries,
              name,
              statement,
              params,
              postgrex_opts,
              retry_stale?,
              pg_error,
              error
            )

          other ->
            other
        end

      {:error, %Error{details: %{reason: reason}}}
      when reason in [:invalid_uuid, :parameter_type_info] ->
        # A cached-plan refusal happens before any statement runs, so the
        # transaction is still clean. Evict and re-describe so DDL (e.g.
        # uuid -> text) or DISCARD ALL never leaves a stale refusal while a
        # genuine invalid UUID is still refused before execution.
        prepare_and_query(
          connection,
          queries,
          name,
          statement,
          params,
          postgrex_opts,
          retry_stale?
        )

      {:error, _} = error ->
        error
    end
  end

  defp handle_cached_error(
         connection,
         queries,
         name,
         statement,
         params,
         postgrex_opts,
         retry_stale?,
         pg_error,
         error
       ) do
    case stale_error_mode(pg_error) do
      :stands ->
        error

      mode ->
        evict_query(queries, name)

        cond do
          idle?(connection) ->
            if mode == :unnamed do
              unnamed_query(connection, statement, params, postgrex_opts)
            else
              prepare_and_query(
                connection,
                queries,
                name,
                statement,
                params,
                postgrex_opts,
                false
              )
            end

          retry_stale? ->
            {:error, %StaleStatement{error: pg_error, mode: mode}}

          true ->
            error
        end
    end
  end

  defp prepare_and_query(
         connection,
         queries,
         name,
         statement,
         params,
         postgrex_opts,
         retry_stale?
       ) do
    evict_query(queries, name)

    prepare_query = %Postgrex.Query{
      name: name,
      cache: :statement,
      statement: statement
    }

    prepare_opts =
      postgrex_opts
      |> Keyword.delete(:cache_statement)
      |> Keyword.put(:postgrex_prepare, true)

    case DBConnection.prepare(connection, prepare_query, prepare_opts) do
      {:ok, %Postgrex.Query{param_oids: param_oids, types: types}} ->
        with {:ok, values} <- bind(params, param_oids, types) do
          # The prepared statement is now in Postgrex's cache under `name`, so
          # Postgrex.query/4 sends only Bind/Execute (1 RT) and keeps the
          # public Postgrex.query/4 execution path observable.
          Postgrex.query(connection, statement, values, postgrex_opts)
        end

      {:error, %Postgrex.Error{postgres: %{pg_code: "42P05"}} = pg_error} = error ->
        cond do
          idle?(connection) -> unnamed_query(connection, statement, params, postgrex_opts)
          retry_stale? -> {:error, %StaleStatement{error: pg_error, mode: :unnamed}}
          true -> error
        end

      {:error, _} = error ->
        error
    end
  end

  defp unnamed_query(connection, statement, params, opts) do
    unnamed_opts = Keyword.delete(opts, :cache_statement)

    # Keep the public Postgrex.query/4 execution path with no server-side name.
    with {:ok, query} <- Postgrex.prepare(connection, "", statement, unnamed_opts),
         {:ok, values} <- bind(params, query.param_oids, query.types) do
      Postgrex.query(connection, statement, values, unnamed_opts)
    end
  end

  defp protocol_cache(%DBConnection{
         pool_ref: {:pool_ref, _pool, _ref, _deadline, holder, lock}
       }) do
    case :ets.lookup(holder, :conn) do
      [
        {:conn, _conn, Postgrex.Protocol, %Postgrex.Protocol{queries: queries, types: types},
         ^lock, _connected_at, _deadline, :ok}
      ]
      when not is_nil(queries) ->
        {:ok, queries, types}

      [
        {:conn, _conn, Postgrex.Protocol, %Postgrex.Protocol{queries: nil}, ^lock, _connected_at,
         _deadline, :ok}
      ] ->
        :unnamed

      _other ->
        :unavailable
    end
  rescue
    ArgumentError -> :unavailable
  end

  defp protocol_cache(_connection), do: :unavailable

  defp lookup_cached_query(queries, name, statement, protocol_types) do
    case :ets.lookup(queries, name) do
      [
        {^name, _ref,
         %Postgrex.Query{
           statement: ^statement,
           param_oids: param_oids,
           types: ^protocol_types
         }}
      ]
      when is_list(param_oids) ->
        {:ok, param_oids, protocol_types}

      _miss ->
        :miss
    end
  rescue
    ArgumentError -> :miss
  end

  defp evict_query(queries, name) do
    :ets.delete(queries, name)
    :ok
  rescue
    ArgumentError -> :ok
  end

  defp idle?(%DBConnection{} = connection), do: DBConnection.status(connection) == :idle
  defp idle?(_connection), do: true

  defp strip_internal_opts(opts) do
    opts
    |> Keyword.delete(:selecto_retry_stale_write)
    |> Keyword.delete(:selecto_force_prepare_write)
  end

  defp bind(params, oids, types), do: bind_params(params, oids, types, [])

  defp bind_params([], [], _types, acc), do: {:ok, :lists.reverse(acc)}

  defp bind_params([param | params], [oid | oids], types, acc) do
    case value(param, oid, types) do
      {:ok, val} -> bind_params(params, oids, types, [val | acc])
      error -> error
    end
  end

  defp bind_params([], _oids, _types, acc), do: {:ok, :lists.reverse(acc)}

  defp bind_params([%__MODULE__{} | _params], [], _types, _acc), do: missing_type_info()

  defp bind_params([param | params], [], types, acc),
    do: bind_params(params, [], types, [param | acc])

  defp value(%__MODULE__{} = param, 2950, _types), do: uuid(param)

  # Postgrex 0.22's already-loaded TypeInfo is keyed by the OID supplied by
  # this fresh description. A UUID domain has uuid_send even when the host
  # replaces the UUID extension (or shares one extension across several types).
  # Read the server's type identity, not an extension module-name heuristic.
  # No adapter cache is created; missing metadata refuses before execution.
  defp value(%__MODULE__{} = param, oid, {_module, table}) do
    case :ets.lookup(table, oid) do
      [{^oid, %Postgrex.TypeInfo{send: "uuid_send"}, _codec}] -> uuid(param)
      [{^oid, %Postgrex.TypeInfo{}, _codec}] -> {:ok, param.value}
      _missing -> missing_type_info()
    end
  end

  defp value(%__MODULE__{}, _oid, _types), do: missing_type_info()
  defp value(value, _oid, _types), do: {:ok, value}

  defp missing_type_info do
    {:error,
     Error.new(:query_enforcement, "PostgreSQL cannot read the parameter's type identity",
       details: %{
         code: :query_rule_not_evaluable,
         reason: :parameter_type_info,
         adapter: :postgresql
       }
     )}
  end

  defp uuid(%{value: value}) when byte_size(value) == 16, do: {:ok, value}

  # Capitals are the same uuid here; the core compares a tenant with those of the host before.
  defp uuid(%{value: value, field: field}) do
    if Regex.match?(@uuid, value) do
      {:ok, value |> String.replace("-", "") |> Base.decode16!(case: :mixed)}
    else
      {:error,
       Error.new(:query_enforcement, "PostgreSQL refuses a value that is no canonical uuid",
         details: %{
           code: :query_rule_not_evaluable,
           reason: :invalid_uuid,
           field: to_string(field),
           adapter: :postgresql
         }
       )}
    end
  end
end
