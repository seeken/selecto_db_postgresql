defmodule SelectoDBPostgreSQL.DBContext do
  @moduledoc false
  alias Selecto.DBContext, as: Contract
  alias SelectoDBPostgreSQL.DBContext.RoleCache

  def admit(_execute, nil, _own?, _connection), do: :ok

  def admit(execute, context, own?, connection) do
    case check(execute, context, own?, connection) do
      {:ok, _prior} -> :ok
      failure -> failure
    end
  end

  def host_read(execute, context, connection, timeout),
    do: check(execute, Map.put(context, :timeout, timeout), false, connection)

  # One stable parameter grammar regardless of the number of settings or a
  # first-use cache miss. All request values travel in extended-protocol binds.
  # MATERIALIZED dependencies fence role/catalog admission before mutations.
  defp check(execute, context, own?, connection) do
    key = {context.identity, connection_identity(connection), context.role}
    {login, backend} = if(context.role, do: RoleCache.get(key)) || {nil, nil}
    names = Enum.map(context.settings, &elem(&1, 0))
    values = Enum.map(context.settings, &elem(&1, 1))
    timeout = Map.get(context, :timeout)
    params = [context.role, login, backend, names, values, if(timeout, do: to_string(timeout))]

    role =
      if own?,
        do: "pg_catalog.set_config('role', $1::pg_catalog.text, true)",
        else: "current_user::pg_catalog.text"

    setting =
      if own?,
        do: "pg_catalog.set_config(setting, value, true)",
        else: "pg_catalog.current_setting(setting, true)"

    matches =
      "($1::pg_catalog.text IS NULL OR effective OPERATOR(pg_catalog.=) $1::pg_catalog.text) AND actual OPERATOR(pg_catalog.=) $5::pg_catalog.text[]"

    admitted = if own?, do: "safe", else: "safe AND (#{matches})"

    sql = """
    WITH admission AS MATERIALIZED (
      SELECT CASE WHEN $1::pg_catalog.text IS NOT NULL
        AND session_user::pg_catalog.text OPERATOR(pg_catalog.=) $2::pg_catalog.text
        AND pg_catalog.pg_backend_pid() OPERATOR(pg_catalog.=) $3::pg_catalog.int4
      THEN true ELSE COALESCE((
        SELECT NOT rolsuper AND NOT rolbypassrls AND pg_catalog.pg_has_role(session_user, oid,
          CASE WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 OPERATOR(pg_catalog.>=) 160000 THEN 'SET' ELSE 'MEMBER' END)
        FROM pg_catalog.pg_roles
        WHERE rolname::pg_catalog.text OPERATOR(pg_catalog.=) COALESCE($1::pg_catalog.text, current_user::pg_catalog.text)
      ), false) END AS safe
    ), role_context AS MATERIALIZED (
      SELECT safe, CASE WHEN safe AND $1::pg_catalog.text IS NOT NULL THEN #{role}
        ELSE current_user::pg_catalog.text END AS effective FROM admission
    ), settings_context AS MATERIALIZED (
      SELECT safe, effective, ARRAY(
        SELECT CASE WHEN safe THEN #{setting} ELSE NULL::pg_catalog.text END
        FROM ROWS FROM (pg_catalog.unnest($4::pg_catalog.text[]), pg_catalog.unnest($5::pg_catalog.text[])) WITH ORDINALITY AS s(setting, value, ordinal)
        ORDER BY ordinal
      ) AS actual FROM role_context
    ), boundary AS MATERIALIZED (
      SELECT *, pg_catalog.current_setting('statement_timeout') AS prior,
        pg_catalog.pg_client_encoding() AS encoding FROM settings_context
    )
    SELECT safe, effective, session_user::pg_catalog.text, pg_catalog.pg_backend_pid(), actual, encoding, prior,
      CASE WHEN #{admitted} AND encoding OPERATOR(pg_catalog.=) 'UTF8' AND $6::pg_catalog.text IS NOT NULL
        THEN pg_catalog.set_config('statement_timeout', $6::pg_catalog.text, true) ELSE NULL::pg_catalog.text END
    FROM boundary
    """

    case execute.(sql, params) do
      {:ok, %{rows: [[true, effective, actual_login, actual_backend, actual, "UTF8", prior, _]]}} ->
        if own? or ((is_nil(context.role) or effective == context.role) and actual == values) do
          if context.role, do: RoleCache.put(key, {actual_login, actual_backend})
          {:ok, if(timeout, do: prior)}
        else
          {:error, Contract.error(:db_context_mismatch)}
        end

      {:ok, %{rows: [[false | _]]}} ->
        {:error, Contract.error(:db_context_role_refused)}

      _ ->
        {:error, Contract.error(:db_context_refused)}
    end
  rescue
    _ -> {:error, Contract.error(:db_context_refused)}
  catch
    :exit, _ -> {:error, Contract.error(:db_context_refused)}
  end

  defp connection_identity(%DBConnection{pool_ref: pool_ref}), do: elem(pool_ref, 4)
  defp connection_identity(connection), do: connection
end

defmodule SelectoDBPostgreSQL.DBContext.RoleCache do
  @moduledoc false
  use GenServer
  def get(key), do: call({:get, key})
  def put(key, value), do: call({:put, key, value})

  defp call(message) do
    case GenServer.start(__MODULE__, %{}, name: __MODULE__) do
      {:ok, _} -> :ok
      {:error, {:already_started, _}} -> :ok
    end

    GenServer.call(__MODULE__, message)
  end

  @impl true
  def init(state), do: {:ok, state}
  @impl true
  def handle_call({:get, key}, _, state), do: {:reply, Map.get(state, key), state}

  def handle_call({:put, key, value}, _, state) do
    # Bounded, value-free cache. Live session_user/backend identity is compared
    # in the same catalog gate even on a hit (including transaction poolers).
    state = if map_size(state) >= 1024, do: %{}, else: state
    {:reply, :ok, Map.put(state, key, value)}
  end
end
