Code.require_file("../support/wire_trace.exs", __DIR__)

defmodule SelectoDBPostgreSQL.WireTraceIsolationTest do
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions
  alias SelectoDBPostgreSQL.WireTrace

  @moduletag :postgres
  @generated [selecto_read: true, selecto_generated: true]

  setup do
    opts = Keyword.put(ConnectionOptions.options(), :pool_size, 1)
    {:ok, connection} = Adapter.connect(opts)
    {:ok, other} = Postgrex.start_link(opts)
    for pid <- [connection, other], do: Process.unlink(pid)

    table = "selecto_trace_#{System.unique_integer([:positive])}"
    Postgrex.query!(connection, "CREATE TEMP TABLE #{table} (id int PRIMARY KEY)", [])
    Postgrex.query!(connection, "INSERT INTO #{table} VALUES (1)", [])

    on_exit(fn ->
      for pid <- [connection, other], Process.alive?(pid), do: GenServer.stop(pid)
    end)

    %{connection: connection, other: other, table: table}
  end

  test "a cached adapter read counts its own send during an unrelated raw query", ctx do
    sql = "SELECT id FROM #{ctx.table}"
    assert {:ok, %{rows: [[1]]}} = Adapter.execute(ctx.connection, sql, [], @generated)

    {{result, %{rows: [["unrelated"]]}}, frames} =
      WireTrace.frames(fn ->
        with_noise(ctx.other, fn -> Adapter.execute(ctx.connection, sql, [], @generated) end)
      end)

    assert {:ok, %{rows: [[1]]}} = result
    assert length(frames) == 1
  end

  test "a cached Selecto read counts its own send during an unrelated raw query", ctx do
    query = read(ctx.connection, ctx.table)
    assert {:ok, {[[1]], _, _}} = Selecto.execute(query)

    {{result, %{rows: [["unrelated"]]}}, frames} =
      WireTrace.frames(fn -> with_noise(ctx.other, fn -> Selecto.execute(query) end) end)

    assert {:ok, {[[1]], _, _}} = result
    assert length(frames) == 1
  end

  test "two own cached reads still count two sends during unrelated work", ctx do
    sql = "SELECT id FROM #{ctx.table}"
    assert {:ok, %{rows: [[1]]}} = Adapter.execute(ctx.connection, sql, [], @generated)

    {{results, _noise}, frames} =
      WireTrace.frames(fn ->
        with_noise(ctx.other, fn ->
          for _ <- 1..2, do: Adapter.execute(ctx.connection, sql, [], @generated)
        end)
      end)

    assert [{:ok, %{rows: [[1]]}}, {:ok, %{rows: [[1]]}}] = results
    assert length(frames) == 2
  end

  test "an own unprepared query retains both Parse and Bind sends", ctx do
    {result, frames} = WireTrace.frames(fn -> Postgrex.query!(ctx.connection, "SELECT 1", []) end)
    assert %{rows: [[1]]} = result
    assert length(frames) == 2
  end

  test "cached metadata sends nothing while another process queries", ctx do
    assert {:ok, major} = Adapter.server_version_major(ctx.connection)

    {{result, %{rows: [["unrelated"]]}}, frames} =
      WireTrace.frames(fn ->
        with_noise(ctx.other, fn -> Adapter.server_version_major(ctx.connection) end)
      end)

    assert {:ok, ^major} = result
    assert frames == []
  end

  defp with_noise(other, fun) do
    noise = Task.async(fn -> Postgrex.query!(other, "SELECT 'unrelated'", []) end)

    try do
      {fun.(), Task.await(noise)}
    after
      Task.shutdown(noise)
    end
  end

  defp read(connection, table) do
    %{
      name: "Trace isolation",
      source: %{
        source_table: table,
        primary_key: :id,
        fields: [:id],
        redact_fields: [],
        columns: %{id: %{type: :integer}},
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }
    |> Selecto.configure!(connection, adapter: Adapter, validate: false)
    |> Selecto.timezone("UTC")
    |> Selecto.select(["id"])
  end
end
