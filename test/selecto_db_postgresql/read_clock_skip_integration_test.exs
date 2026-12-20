defmodule SelectoDBPostgreSQL.ReadClockSkipIntegrationTest do
  @moduledoc """
  Reads that may skip their clock sample return what they return when every
  read samples: `SamplingAdapter` delegates the declaration, which does not count.
  """

  use ExUnit.Case, async: false

  alias Selecto.Expr, as: X
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  defmodule SamplingAdapter do
    @moduledoc false
    @delegate SelectoDBPostgreSQL.Adapter

    for {function, arity} <- @delegate.__info__(:functions) do
      args = Macro.generate_arguments(arity, __MODULE__)

      def unquote(function)(unquote_splicing(args)),
        do: @delegate.unquote(function)(unquote_splicing(args))
    end
  end

  defmodule TenantAdapter do
    @moduledoc "Sets the tenant in the transaction that a sampled read opens."
    @delegate SelectoDBPostgreSQL.Adapter

    for {function, arity} <- @delegate.__info__(:functions), function != :transaction do
      args = Macro.generate_arguments(arity, __MODULE__)

      def unquote(function)(unquote_splicing(args)),
        do: @delegate.unquote(function)(unquote_splicing(args))
    end

    def transaction(connection, fun, opts \\ []) do
      @delegate.transaction(
        connection,
        fn scoped ->
          Postgrex.query!(scoped, "SELECT set_config('clock_skip.tenant', '3', true)", [])
          fun.(scoped)
        end,
        opts
      )
    end
  end

  defmodule RecompilingAdapter do
    @moduledoc """
    Compiles each statement that skipped its sample again under other clocks, and
    reports the ones that a clock changes, which needed the sample.
    """
    @delegate SelectoDBPostgreSQL.Adapter
    @clocks [
      {"Asia/Tokyo", ~D[2026-12-06]},
      {"America/Los_Angeles", ~D[2025-02-28]},
      {"Etc/UTC", ~D[2024-12-31]}
    ]

    for {function, arity} <- @delegate.__info__(:functions),
        {function, arity} not in [
          prepare_read: 2,
          execute: 4,
          read_clock_independence: 0,
          bare_sql_names: 0
        ] do
      args = Macro.generate_arguments(arity, __MODULE__)

      def unquote(function)(unquote_splicing(args)),
        do: @delegate.unquote(function)(unquote_splicing(args))
    end

    def read_clock_independence, do: __MODULE__
    # Its compiles below go through the adapter it wraps, so it writes names
    # the same way to keep their text comparable.
    def bare_sql_names, do: __MODULE__

    def prepare_read(query, connection) do
      Process.put(__MODULE__, query)
      @delegate.prepare_read(query, connection)
    end

    def execute(connection, sql, params, opts) do
      with %{set: %{read_clock_resolved: false}} = query <- Process.delete(__MODULE__),
           sql = IO.iodata_to_binary(sql),
           # The sample: the attempt that query belongs to was dropped.
           false <- sql =~ "current_setting('TimeZone')" do
        compiled = for {zone, today} <- @clocks, do: compile(query, zone, today)
        send(self(), {:kept, Enum.any?(compiled, &(&1 != {sql, params}))})
      end

      @delegate.execute(connection, sql, params, opts)
    end

    defp compile(query, zone, today) do
      clock = %{read_clock_resolved: true, timezone: zone, read_today: today}
      Selecto.to_sql(%{query | adapter: @delegate, set: Map.merge(query.set, clock)})
    end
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
          fields: [:id, :at, :age, :at_day, :at_text, :at_span],
          columns: %{
            id: %{type: :integer},
            at: %{type: :utc_datetime},
            at_span: %{
              type: :integer,
              computed: computed.(["days_between", ["field", "at"], ["field", "at"]])
            },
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

  # Every public way to use the zone or today, and reads that use neither.
  defp constructs(engine) do
    base = engine |> Selecto.select(["id"]) |> Selecto.order_by(["id"])
    filter = &Selecto.filter(base, [&1])
    select = &Selecto.select(base, &1)
    days = [{0, 2, "New"}, {3, 99, "Older"}]
    bucket = &select.([{:bucket, "at", %{kind: &1, ranges: &2}}])

    dependent = %{
      on_day: filter.(X.on("at", "2026-12-06")),
      on_month: filter.(X.on("at", "2026-12")),
      not_on_day: filter.({:not, X.on("at", "2026-12-06")}),
      period: filter.({"at", {:on, "2026-12-06"}}),
      today: filter.(X.date_shortcut("at", "today")),
      this_month: filter.(X.date_shortcut("at", "this_month")),
      age: filter.({"age", {:<, 5}}),
      select_age: select.(["id", "age"]),
      local_span: select.(["id", "at_span"]),
      format: select.([{:datetime_format, "at", "YYYY-MM-DD HH24", %{}}]),
      part: select.([{:datetime_extract, "at", "day", %{}}]),
      order: Selecto.order_by(base, ["age"]),
      elapsed_days: bucket.(:elapsed_days_ranges, days),
      relative_days: bucket.(:date_relative_ranges, [{"today", "today", "Today"}]),
      months: bucket.(:month_ranges, [{0, 0, "This"}, {1, 1, "Previous"}]),
      token: Selecto.as_of(select.(["id", "age"]), "yesterday")
    }

    independent = %{
      plain: base,
      # The server casts in its session's zone. A sample names that zone, with the same rows.
      server_day: select.(["id", "at_day"]),
      key: filter.({"id", 1}),
      instant: filter.({"at", {:>, ~U[2026-12-01 00:00:00Z]}}),
      count: Selecto.select(engine, [{:count, "*"}]),
      group:
        engine
        |> Selecto.select(["at", {:count, "*"}])
        |> Selecto.group_by(["at"])
        |> Selecto.order_by(["at"])
    }

    {dependent, independent}
  end

  defp rows(query) do
    assert {:ok, {rows, columns, _aliases}} = Selecto.execute(query)
    {rows, columns}
  end

  test "no statement that skips the sample would change with the clock", %{table: table} do
    Postgrex.query!(
      start_pool(pool_size: 1),
      # The same instants fall on 6 December in Tokyo and 5 December in UTC.
      "UPDATE #{table} SET at = '2026-12-05 20:00+00' WHERE id < 4",
      []
    )

    for zone <- ["Asia/Tokyo", "America/Los_Angeles", "UTC"] do
      pool = start_pool(pool_size: 1, parameters: [TimeZone: zone])
      {dependent, independent} = constructs(engine(pool, table, RecompilingAdapter))
      {sampled, sampled_independent} = constructs(engine(pool, table, SamplingAdapter))

      for {name, query} <- dependent do
        assert {zone, name, rows(query)} == {zone, name, rows(sampled[name])}
        refute_received {:kept, _}, "#{name} skipped the sample"
      end

      for {name, query} <- independent do
        # PostgreSQL names an unaliased cast after its argument, so not by column.
        {rows, _columns} = rows(query)
        {sampled_rows, _columns} = rows(sampled_independent[name])
        assert {zone, name, rows} == {zone, name, sampled_rows}
        assert_received {:kept, changes?}, "#{name} was sampled"
        assert changes? == (name == :server_day), "#{name} changes with the clock"
      end
    end
  end

  test "an adapter that wraps this one keeps the transaction it relies on", %{table: table} do
    view = table <> "_tenant"
    pool = start_pool(pool_size: 1)

    Postgrex.query!(
      pool,
      "CREATE TEMPORARY VIEW #{view} AS SELECT * FROM #{table} " <>
        "WHERE id = coalesce(nullif(current_setting('clock_skip.tenant', true), '')::int, id)",
      []
    )

    assert {:ok, {[[3]], _, _}} =
             pool |> engine(view, TenantAdapter) |> Selecto.select(["id"]) |> Selecto.execute()
  end

  test "a telemetry handler may read during a compile", %{table: table} do
    pool = start_pool(pool_size: 1)
    Postgrex.query!(pool, "UPDATE #{table} SET at = '2026-12-05 20:00+00' WHERE id < 4", [])
    # The other rows are dated from the day the test runs; keep them off the day read below.
    Postgrex.query!(pool, "UPDATE #{table} SET at = '2026-11-01 12:00+00' WHERE id >= 4", [])

    day =
      pool
      |> engine(table)
      |> Selecto.select(["id"])
      |> Selecto.filter([X.on("at", "2026-12-06")])

    tokyo = day |> Selecto.order_by(["id"]) |> Selecto.timezone("Asia/Tokyo")
    test = self()

    for phase <- [:start, :stop],
        outer <- [
          pool |> engine(table) |> Selecto.select(["id"]),
          Selecto.timezone(day, "America/Los_Angeles")
        ] do
      handler = {__MODULE__, make_ref()}

      :telemetry.attach(
        handler,
        [:selecto, :telemetry, :compile, phase],
        fn _, _, _, _ ->
          if self() == test and is_nil(Process.put(:handling, true)) do
            send(test, {:handled, Selecto.execute(tokyo)})
            Process.delete(:handling)
          end
        end,
        nil
      )

      assert {:ok, _} = Selecto.execute(outer)
      assert_received {:handled, {:ok, {[[1], [2], [3]], _, _}}}
      assert Enum.any?(:telemetry.list_handlers([:selecto]), &(&1.id == handler))
      :telemetry.detach(handler)
    end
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
