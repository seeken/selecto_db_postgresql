defmodule SelectoDBPostgreSQL.TransactionHooksIntegrationTest do
  use ExUnit.Case, async: false

  alias Selecto.Performance.Hooks
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup do
    pool = start_supervised!({Postgrex, Keyword.put(ConnectionOptions.options(), :pool_size, 1)})
    table = "selecto_tx_hooks_#{System.unique_integer([:positive])}"
    Postgrex.query!(pool, "CREATE TABLE #{table} (id integer PRIMARY KEY)", [])
    Postgrex.query!(pool, "INSERT INTO #{table} VALUES (1)", [])

    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(ConnectionOptions.options())
      Postgrex.query!(cleanup, "DROP TABLE IF EXISTS #{table}", [])
      GenServer.stop(cleanup)
    end)

    domain = %{
      name: "Transaction hooks",
      source: %{
        source_table: table,
        primary_key: :id,
        fields: [:id],
        columns: %{id: %{type: :integer}},
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }

    engine = Selecto.configure!(domain, pool, adapter: Adapter, rollup_sort_fix: false)
    %{engine: engine, pool: pool, table: table}
  end

  for hooked? <- [false, true] do
    test "public reads commit with registered hooks=#{hooked?}", ctx do
      with_hooks(unquote(hooked?), fn owner ->
        assert {:ok, :done} =
                 Selecto.transaction(ctx.engine, fn tx ->
                   Postgrex.query!(tx.connection, "INSERT INTO #{ctx.table} VALUES (2)", [])
                   query = Selecto.select(tx, ["id"])
                   assert {:ok, {rows, _, _}} = Selecto.execute(query, timeout: 1_000)
                   assert Enum.sort(rows) == [[1], [2]]
                   if unquote(hooked?), do: assert_received({:execution_hook, ^owner})

                   assert {:ok, {rows, _, _}, _} =
                            Selecto.execute_with_metadata(query, timeout: 1_000)

                   assert Enum.sort(rows) == [[1], [2]]
                   assert {:ok, 2, _} = Selecto.execute_count_with_metadata(query, timeout: 1_000)

                   task = Task.async(fn -> Selecto.execute(query) end)
                   assert {:error, %Selecto.Error{code: :stale_transaction}} = Task.await(task)
                   :done
                 end)

        assert Postgrex.query!(ctx.pool, "SELECT id FROM #{ctx.table} ORDER BY id", []).rows ==
                 [[1], [2]]
      end)
    end
  end

  test "a hooked transactional query retains its adapter deadline and rolls back", ctx do
    with_hooks(true, fn _owner ->
      assert {:error, %Selecto.Error{}} =
               Selecto.transaction(ctx.engine, fn tx ->
                 Postgrex.query!(tx.connection, "INSERT INTO #{ctx.table} VALUES (2)", [])
                 query = Selecto.select(tx, [{:raw_sql, "pg_sleep(0.2)"}])

                 assert {:error, %Selecto.Error{type: :timeout_error}} =
                          Selecto.execute(query, timeout: 10)

                 :ignored_failure
               end)

      assert Postgrex.query!(ctx.pool, "SELECT id FROM #{ctx.table} ORDER BY id", []).rows == [
               [1]
             ]
    end)
  end

  defp with_hooks(hooked?, callback) do
    snapshot = Hooks.snapshot_hooks()
    Hooks.restore_hooks(%{})
    owner = self()

    try do
      if hooked? do
        Hooks.register(:before_execution, fn context ->
          send(owner, {:execution_hook, self()})
          context
        end)
      end

      callback.(owner)
    after
      Hooks.restore_hooks(snapshot)
    end
  end
end
