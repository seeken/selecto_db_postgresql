defmodule SelectoDBPostgreSQL.StreamBatchesIntegrationTest do
  # Selecto.stream_batches/2 on PostgreSQL: each Postgrex.stream/4 portal
  # fetch is one batch, the batches carry exactly the rows execute/2 returns,
  # and an early halt or a failed fetch leaves no transaction open on the
  # connection. Every test runs in an ephemeral schema of its own.
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres
  @rows 2_345

  setup do
    schema = "sel_batches_#{System.unique_integer([:positive])}"
    base = ConnectionOptions.options()
    {:ok, admin} = Postgrex.start_link(base)
    Postgrex.query!(admin, ~s(CREATE SCHEMA "#{schema}"), [])

    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(base)
      Postgrex.query!(cleanup, ~s(DROP SCHEMA "#{schema}" CASCADE), [])
      GenServer.stop(cleanup)
    end)

    GenServer.stop(admin)

    opts =
      base
      |> Keyword.put(:pool_size, 1)
      |> Keyword.put(:parameters, search_path: schema)

    pool = start_supervised!({Postgrex, opts})

    Postgrex.query!(
      pool,
      """
      CREATE TABLE lines (
        id integer PRIMARY KEY,
        amount numeric(12, 4),
        label text,
        created_at timestamp,
        shipped_on date,
        payload jsonb
      )
      """,
      []
    )

    Postgrex.query!(
      pool,
      """
      INSERT INTO lines
      SELECT g,
             CASE WHEN g % 7 = 0 THEN NULL ELSE (g * 1.0625)::numeric(12, 4) END,
             CASE g % 4
               WHEN 0 THEN 'plain ' || g
               WHEN 1 THEN 'comma, "quoted"' || chr(10) || 'line'
               WHEN 2 THEN 'nbsp' || chr(160) || '東京'
               ELSE '=SUM(A1)'
             END,
             timestamp '2026-01-01 00:00:00' + g * interval '1 minute 1.5 second',
             date '2026-01-01' + g,
             jsonb_build_object('n', g, 'tags', jsonb_build_array('a', g % 3))
      FROM generate_series(1, $1) AS g
      """,
      [@rows]
    )

    %{pool: pool}
  end

  defp query(connection) do
    %{
      name: "StreamBatches",
      source: %{
        source_table: "lines",
        primary_key: :id,
        fields: [:id, :amount, :label, :created_at, :shipped_on, :payload],
        columns: %{
          id: %{type: :integer},
          amount: %{type: :decimal},
          label: %{type: :string},
          created_at: %{type: :naive_datetime},
          shipped_on: %{type: :date},
          payload: %{type: :jsonb}
        },
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      custom_columns: %{"failing" => %{type: :integer, select: "1 / (id - 1500)"}}
    }
    |> Selecto.configure!(connection, adapter: Adapter)
    |> Selecto.select(["id", "amount", "label", "created_at", "shipped_on", "payload"])
    |> Selecto.order_by(["id"])
  end

  defp batch_rows(batches), do: Enum.flat_map(batches, fn {rows, _columns, _aliases} -> rows end)

  defp assert_connection_idle(pool) do
    # pool_size 1: a cursor or transaction still holding the only connection
    # would make this read queue and time out. Streams read in a READ ONLY
    # transaction, so one left open on the connection would show here, and
    # no other backend of this database may sit idle in a transaction.
    assert %{rows: [["off", 0]]} =
             Postgrex.query!(
               pool,
               "SELECT current_setting('transaction_read_only'), " <>
                 "(SELECT count(*)::int FROM pg_stat_activity " <>
                 "WHERE datname = current_database() AND pid <> pg_backend_pid() " <>
                 "AND state LIKE 'idle in transaction%')",
               [],
               timeout: 2_000
             )
  end

  test "the adapter declares driver batches" do
    assert Adapter.supports?(:stream_batches)
  end

  test "each portal fetch is one batch and the rows are exactly execute/2's", %{pool: pool} do
    query = query(pool)
    assert {:ok, {rows, columns, aliases}} = Selecto.execute(query)
    assert length(rows) == @rows

    assert {:ok, stream} = Selecto.stream_batches(query, max_rows: 1_000)
    batches = Enum.to_list(stream)

    assert Enum.map(batches, fn {rows, _, _} -> length(rows) end) == [1_000, 1_000, 345]
    assert Enum.all?(batches, fn {_rows, c, a} -> c == columns and a == aliases end)
    assert batch_rows(batches) == rows
    assert_connection_idle(pool)
  end

  test "a batch stream inside a transaction scope reads in the caller", %{pool: pool} do
    query = query(pool)
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)

    assert {:ok, sizes_and_rows} =
             Selecto.transaction(query, fn tx ->
               {:ok, stream} = Selecto.stream_batches(tx, max_rows: 700)
               batches = Enum.to_list(stream)
               {Enum.map(batches, fn {rows, _, _} -> length(rows) end), batch_rows(batches)}
             end)

    assert sizes_and_rows == {[700, 700, 700, 245], rows}
    assert_connection_idle(pool)
  end

  test "an early halt closes the cursor and its transaction", %{pool: pool} do
    assert {:ok, stream} = Selecto.stream_batches(query(pool), max_rows: 500)
    assert [{first, _columns, _aliases}] = Enum.take(stream, 1)
    assert length(first) == 500
    assert_connection_idle(pool)

    # The connection serves the next export in full.
    assert {:ok, stream} = Selecto.stream_batches(query(pool), max_rows: 500)
    assert length(batch_rows(Enum.to_list(stream))) == @rows
  end

  test "a fetch that fails raises Selecto.Error and leaves the connection idle", %{pool: pool} do
    query = query(pool) |> Selecto.select(["failing"])
    assert {:ok, stream} = Selecto.stream_batches(query, max_rows: 500)

    error = assert_raise Selecto.Error, fn -> Enum.to_list(stream) end
    assert error.type in [:query_error, :database_error, :execution_error]
    assert_connection_idle(pool)
  end
end
