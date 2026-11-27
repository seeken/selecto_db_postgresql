defmodule SelectoDBPostgreSQL.TransactionCacheTest do
  use ExUnit.Case, async: false

  alias Selecto.Error
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup do
    {:ok, pool} = Postgrex.start_link(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    Process.unlink(pool)
    table = "selecto_tx_cache_#{System.unique_integer([:positive])}"
    Postgrex.query!(pool, "CREATE TABLE #{table} (id integer PRIMARY KEY)", [])
    Postgrex.query!(pool, "INSERT INTO #{table} VALUES (1)", [])

    on_exit(fn ->
      if Process.alive?(pool) do
        Postgrex.query!(pool, "DROP TABLE IF EXISTS #{table}", [])
        GenServer.stop(pool)
      end
    end)

    domain = %{
      name: "Transaction cache",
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

  test "a rolled-back transaction never publishes its rows into the shared cache", ctx do
    reason = Error.new(:transaction_rollback, "abort")

    assert {:error, ^reason} =
             Selecto.transaction(ctx.engine, fn tx ->
               Postgrex.query!(tx.connection, "INSERT INTO #{ctx.table} VALUES (2)", [])
               assert count(tx, cache: true) == 2
               Selecto.rollback(tx, reason)
             end)

    assert Postgrex.query!(ctx.pool, "SELECT count(*)::int FROM #{ctx.table}", []).rows == [[1]]
    assert count(ctx.engine, cache: true) == 1
  end

  test "a transaction bypasses an earlier shared cache entry", ctx do
    assert count(ctx.engine, cache: true) == 1
    reason = Error.new(:transaction_rollback, "abort")

    assert {:error, ^reason} =
             Selecto.transaction(ctx.engine, fn tx ->
               Postgrex.query!(tx.connection, "INSERT INTO #{ctx.table} VALUES (2)", [])
               assert count(tx, cache: true) == 2
               Selecto.rollback(tx, reason)
             end)

    assert count(ctx.engine, cache: true) == 1
  end

  defp count(engine, opts) do
    query = Selecto.select(engine, [{:raw_sql, "count(*)::int"}])
    assert {:ok, {[[count]], _, _}} = Selecto.execute(query, opts)
    count
  end
end
