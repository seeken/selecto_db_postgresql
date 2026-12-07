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
    identity = connection_identity(connection)
    key = if identity, do: {context.identity, identity, context.role}
    {login, backend} = if(context.role && key, do: RoleCache.get(key)) || {nil, nil}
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

    read_only =
      if context[:read_only?],
        do: ", pg_catalog.set_config('transaction_read_only', 'on', true) AS read_only",
        else: ""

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
        pg_catalog.pg_client_encoding() AS encoding#{read_only} FROM settings_context
    )
    SELECT safe, effective, session_user::pg_catalog.text, pg_catalog.pg_backend_pid(), actual, encoding, prior,
      CASE WHEN #{admitted} AND encoding OPERATOR(pg_catalog.=) 'UTF8' AND $6::pg_catalog.text IS NOT NULL
        THEN pg_catalog.set_config('statement_timeout', $6::pg_catalog.text, true) ELSE NULL::pg_catalog.text END
    FROM boundary
    """

    case execute.(sql, params) do
      {:ok, %{rows: [[true, effective, actual_login, actual_backend, actual, "UTF8", prior, _]]}} ->
        if own? or ((is_nil(context.role) or effective == context.role) and actual == values) do
          if context.role && key, do: RoleCache.put(key, {actual_login, actual_backend})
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

  # DBConnection has no public physical-connection identity. Recognize the
  # tested Holder layout; a changed layout merely disables caching. SQL still
  # checks live session_user/backend PID even on cache hits.
  defp connection_identity(%DBConnection{pool_ref: {:pool_ref, _, _, _, holder, _}})
       when is_reference(holder), do: holder

  defp connection_identity(%DBConnection{}), do: nil
  defp connection_identity(connection), do: connection
end

defmodule SelectoDBPostgreSQL.DBContext.RoleCache do
  @moduledoc false
  use GenServer

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  def get(key) do
    case :ets.lookup(__MODULE__, :erlang.phash2(key, 1024)) do
      [{_slot, ^key, value}] -> value
      _ -> nil
    end
  rescue
    ArgumentError -> nil
  end

  def put(key, value) do
    # Bounded, value-free optimization. Admission remains correct if the cache
    # is absent during a supervisor restart or another writer replaces a slot.
    # Fixed slots make the bound exact even with concurrent writers. A hash
    # collision only evicts an optimization; lookup compares the full key.
    :ets.insert(__MODULE__, {:erlang.phash2(key, 1024), key, value})
    :ok
  rescue
    ArgumentError -> :ok
  end

  @impl true
  def init(_opts) do
    :ets.new(__MODULE__, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])

    {:ok, nil}
  end
end
