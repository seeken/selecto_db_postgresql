defmodule SelectoDBPostgreSQL.ReadClockSkipIntegrationTest do
  @moduledoc """
  Reads that may skip their clock sample return what they return when every
  read samples: `SamplingAdapter` is the adapter without the declaration.
  """

  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  defmodule SamplingAdapter do
    @moduledoc false
    @delegate SelectoDBPostgreSQL.Adapter

    for {function, arity} <- @delegate.__info__(:functions), function != :supports? do
      args = Macro.generate_arguments(arity, __MODULE__)

      def unquote(function)(unquote_splicing(args)),
        do: @delegate.unquote(function)(unquote_splicing(args))
    end

    def supports?(:read_clock_independence), do: false
    def supports?(feature), do: @delegate.supports?(feature)
  end

  defmodule Repo do
    use Ecto.Repo, otp_app: :selecto_db_postgresql, adapter: Ecto.Adapters.Postgres
  end

  setup do
    pool = start_pool(pool_size: 1)
    table = "clock_skip_#{System.unique_integer([:positive])}"
    Postgrex.query!(pool, "CREATE TABLE #{table} (id integer PRIMARY KEY, at timestamptz)", [])

    Postgrex.query!(
      pool,
      "INSERT INTO #{table} SELECT g, now() - g * interval '1 day' FROM generate_series(1, 20) g",
      []
    )

    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(ConnectionOptions.options())
      Postgrex.query!(cleanup, "DROP TABLE #{table}", [])
      GenServer.stop(cleanup)
    end)

    %{pool: pool, table: table}
  end

  defp start_pool(opts),
    do:
      start_supervised!({Postgrex, Keyword.merge(ConnectionOptions.options(), opts)},
        id: make_ref()
      )

  defp engine(connection, table, adapter \\ Adapter) do
    computed = &%{kind: :expression, expression: &1}

    Selecto.configure!(
      %{
        name: "ClockSkip",
        source: %{
          source_table: table,
          primary_key: :id,
          fields: [:id, :at, :age, :at_day, :at_text],
          columns: %{
            id: %{type: :integer},
            at: %{type: :utc_datetime},
            age: %{
              type: :integer,
              computed: computed.(["days_between", ["field", "at"], ["now"]])
            },
            at_day: %{type: :date, computed: computed.(["cast", ["field", "at"], "date"])},
            at_text: %{type: :string, computed: computed.(["cast", ["field", "at"], "string"])}
          },
          associations: %{}
        },
        schemas: %{},
        joins: %{}
      },
      connection,
      adapter: adapter
    )
  end

  # The CTE holds the ids its builder finds: first with the clock, then, after a
  # read without it, as a query over them.
  defp recent(base, find \\ &Selecto.execute/1) do
    build = fn ->
      aged = base |> Selecto.select(["id"]) |> Selecto.filter([{"age", {:<, 5}}])

      ids =
        case find.(aged) do
          {:ok, {rows, _, _}} -> List.flatten(rows)
          _error -> []
        end

      {:ok, _} =
        base |> Selecto.select(["id"]) |> Selecto.filter([{"id", 1}]) |> Selecto.execute()

      base |> Selecto.select(["id"]) |> Selecto.filter([{"id", {:in, ids}}])
    end

    base
    |> Selecto.with_cte("recent", build,
      columns: ["id"],
      join: [owner_key: :id, related_key: :id, type: :inner, fields: :infer]
    )
    |> Selecto.select(["id", "recent.id"])
    |> Selecto.order_by(["id"])
  end

  test "a CTE builder's own reads give the outer read the same rows", %{table: table} do
    pool = start_pool(pool_size: 3)

    start_supervised!(
      {Repo, Keyword.merge(ConnectionOptions.options(), pool_size: 3, log: false)}
    )

    caught = fn read ->
      try do
        Selecto.execute(read)
      catch
        _kind, _reason -> :caught
      end
    end

    in_repo = fn read -> elem(Repo.transaction(fn -> Selecto.execute(read) end), 1) end

    for {name, run} <- [
          pool: fn adapter -> pool |> engine(table, adapter) |> recent() |> Selecto.execute() end,
          caught: fn adapter ->
            pool |> engine(table, adapter) |> recent(caught) |> Selecto.execute()
          end,
          transaction: fn adapter ->
            {:ok, result} =
              pool
              |> engine(table, adapter)
              |> Selecto.transaction(&(&1 |> recent() |> Selecto.execute()))

            result
          end,
          # A failure inside the builder's nested transaction would end the host's.
          host_transaction: fn adapter ->
            {:ok, result} =
              Repo.transaction(fn ->
                Repo |> engine(table, adapter) |> recent(in_repo) |> Selecto.execute()
              end)

            result
          end
        ] do
      assert {name, {:ok, {rows, _, _}} = result} = {name, run.(Adapter)}
      assert {name, length(rows)} == {name, 4}
      assert {name, result} == {name, run.(SamplingAdapter)}
    end
  end

  test "the result cache never carries one session's zone to another", %{table: table} do
    Postgrex.query!(
      start_pool(pool_size: 1),
      "UPDATE #{table} SET at = '2026-12-07 03:00+00' WHERE id = 1",
      []
    )

    opts = [cache: true, cache_namespace: table]

    for {field, denver, tokyo} <- [
          {"at_day", ~D[2026-12-06], ~D[2026-12-07]},
          {"at_text", "2026-12-06 20:00:00-07", "2026-12-07 12:00:00+09"}
        ],
        {zone, expected} <- [{"America/Denver", denver}, {"Asia/Tokyo", tokyo}] do
      pool = start_pool(pool_size: 1, parameters: [TimeZone: zone])
      read = pool |> engine(table) |> Selecto.select([field]) |> Selecto.filter([{"id", 1}])
      assert {:ok, {[[^expected]], _, _}} = Selecto.execute(read, opts)
    end
  end

  test "a date filter in a CTE needs no second connection", %{pool: pool, table: table} do
    base = engine(pool, table)
    month = base |> Selecto.select(["id"]) |> Selecto.filter([{"at", {:on, "2026-12"}}])
    read = base |> Selecto.select(["id"]) |> Selecto.with_cte("month", fn -> month end)

    # The only connection holds the read's transaction: asking the pool for the
    # zone would wait until the pool gives up.
    {time, result} = :timer.tc(fn -> Selecto.execute(read, timeout: 5_000) end)
    assert {:ok, {rows, _, _}} = result
    assert length(rows) == 20
    assert time < 4_000_000
  end
end
