defmodule SelectoDBPostgreSQL.CallLimitIntegrationTest do
  use ExUnit.Case, async: false

  # A server that stops answering, before the statements that ask for the columns of the
  # table and for the server's version.

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres
  @table "call_limit_items"

  defmodule Repo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  @domain %{
    name: "Items",
    source: %{
      source_table: @table,
      primary_key: :id,
      tenant_field: :tenant_id,
      fields: [:id, :name, :tenant_id],
      redact_fields: [],
      columns: %{
        id: %{type: :integer},
        name: %{type: :string},
        tenant_id: %{type: :integer}
      },
      associations: %{}
    },
    schemas: %{},
    joins: %{},
    writes: %{
      schema_version: 1,
      operations: %{insert: %{enabled: true}, update: %{enabled: true}},
      fields: %{
        id: %{insertable: true},
        name: %{insertable: true, updatable: true},
        tenant_id: %{}
      },
      scope: %{tenant: %{field: :tenant_id, required: true}}
    }
  }

  setup do
    options = ConnectionOptions.options()
    direct = start_supervised!({Postgrex, options}, id: :direct)

    for sql <- [
          "DROP TABLE IF EXISTS #{@table}",
          "CREATE TABLE #{@table} (id INT PRIMARY KEY, name TEXT, tenant_id INT)",
          "INSERT INTO #{@table} VALUES (1, 'one', 1), (2, 'two', 2)"
        ],
        do: Postgrex.query!(direct, sql, [])

    relay = relay(options[:port])
    relayed = Keyword.merge(options, hostname: "127.0.0.1", port: relay.port, pool_size: 1)
    pool = start_supervised!({Postgrex, relayed}, id: :relayed)
    start_supervised!({Repo, [log: false] ++ relayed})

    %{pool: pool, relay: relay, direct: direct}
  end

  test "a write's timeout covers the statement for the columns", context do
    %{pool: pool, relay: relay} = context
    # The new row has to meet this condition, so its insert asks for the columns first.
    engine = engine(pool, Map.put(@domain, :required_filters, [{"name", "new"}]))
    assert {:ok, _result} = SelectoUpdato.execute(insert(engine, 3), engine, timeout: 5_000)

    for write <- [
          &SelectoUpdato.execute(insert(engine, &1), engine, timeout: 1_000),
          &SelectoUpdato.execute(insert(engine, &1, timeout: 1_000), engine),
          &SelectoUpdato.run(batch(insert(engine, &1)), engine, timeout: 1_000),
          &SelectoUpdato.run(batch(insert(engine, &1, timeout: 1_000)), engine)
        ] do
      refused_in_time(relay, engine, fn -> write.(4) end)
    end

    assert stored(context) == [[1], [2], [3]]
  end

  # A repository keeps no version of its server, so each write asks for it.
  test "a write's timeout covers the statement for the server's version", context do
    engine = engine(Repo)

    update = fn name, opts ->
      engine
      |> SelectoUpdato.new(opts)
      |> SelectoUpdato.filter({:id, 1})
      |> SelectoUpdato.update(%{name: name})
    end

    assert {:ok, _result} = SelectoUpdato.execute(update.("new", []), engine, timeout: 5_000)

    refused_in_time(context.relay, engine, fn ->
      SelectoUpdato.execute(update.("late", []), engine, timeout: 1_000)
    end)

    refused_in_time(context.relay, engine, fn ->
      SelectoUpdato.execute(insert(engine, 4), engine, timeout: 1_000)
    end)

    assert %{rows: [["new"]]} =
             Postgrex.query!(context.direct, "SELECT name FROM #{@table} WHERE id = 1", [])

    assert stored(context) == [[1], [2]]
  end

  defp refused_in_time(relay, engine, write) do
    assert {:ok, _rows} = Selecto.execute(Selecto.select(engine, ["id"]))
    silence(relay)
    {milliseconds, result} = timed(write)
    assert {:error, %Selecto.Error{type: :timeout_error, details: %{timeout: 1_000}}} = result
    assert milliseconds in 900..4_000
  end

  defp engine(connection, domain \\ @domain) do
    domain
    |> Selecto.configure!(connection, adapter: Adapter)
    |> Selecto.with_tenant(%{tenant_id: 1, tenant_field: "tenant_id"})
    |> Selecto.require_tenant_filter("tenant_id", 1)
  end

  defp insert(engine, id, opts \\ []),
    do: engine |> SelectoUpdato.new(opts) |> SelectoUpdato.insert(%{id: id, name: "new"})

  defp batch(operation), do: %{SelectoUpdato.multi() | operations: [{:one, operation}]}

  defp stored(%{direct: direct}),
    do: Postgrex.query!(direct, "SELECT id FROM #{@table} ORDER BY id", []).rows

  defp timed(fun) do
    {microseconds, result} = :timer.tc(fun)
    {div(microseconds, 1_000), result}
  end

  # Passes bytes on until `silence/1`: the connections made before it then stay open and
  # say nothing more.
  defp relay(target_port) do
    socket = [:binary, packet: :raw, active: false, nodelay: true]
    silent = :atomics.new(1, [])
    opened = :atomics.new(1, [])
    {:ok, listener} = :gen_tcp.listen(0, [ip: {127, 0, 0, 1}] ++ socket)
    {:ok, port} = :inet.port(listener)

    acceptor =
      spawn_link(fn ->
        Stream.repeatedly(fn ->
          {:ok, client} = :gen_tcp.accept(listener)
          {:ok, server} = :gen_tcp.connect({127, 0, 0, 1}, target_port, socket)
          number = :atomics.add_get(opened, 1, 1)
          silent? = fn -> :atomics.get(silent, 1) >= number end

          for {from, to} <- [{client, server}, {server, client}],
              do: spawn(fn -> pass_on(from, to, silent?) end)
        end)
        |> Stream.run()
      end)

    :ok = :gen_tcp.controlling_process(listener, acceptor)
    %{port: port, silent: silent, opened: opened}
  end

  defp silence(relay), do: :atomics.put(relay.silent, 1, :atomics.get(relay.opened, 1))

  defp pass_on(from, to, silent?) do
    received = :gen_tcp.recv(from, 0)

    cond do
      silent?.() ->
        Process.sleep(:infinity)

      match?({:ok, _data}, received) and :gen_tcp.send(to, elem(received, 1)) == :ok ->
        pass_on(from, to, silent?)

      true ->
        :gen_tcp.close(to)
    end
  end
end
