defmodule SelectoDBPostgreSQL.DateDurationsTest do
  @moduledoc """
  Hours between dates: a date starts at its first midnight in the effective zone.
  """
  use ExUnit.Case, async: false

  @moduletag :postgres

  alias SelectoDBPostgreSQL.Adapter

  # {starts, ends, hours in Denver}
  @days [
    {"2026-03-01", "2026-03-02", 24},
    {"2026-03-08", "2026-03-09", 23},
    {"2026-11-01", "2026-11-02", 25},
    {"2026-11-02", "2026-11-01", -25},
    {"2026-03-07", "2026-03-08", 24}
  ]

  @column_types %{
    id: :integer,
    starts: :date,
    ends: :date,
    ended: :utc_datetime,
    stored: :utc_datetime,
    wall: :naive_datetime
  }

  setup do
    {:ok, conn} =
      SelectoDBPostgreSQL.Verification.ConnectionOptions.options()
      |> Keyword.put(:pool_size, 1)
      |> Postgrex.start_link()

    Process.unlink(conn)
    on_exit(fn -> if Process.alive?(conn), do: GenServer.stop(conn) end)
    fill(conn)
    %{conn: conn}
  end

  defp sql!(conn, sql), do: Postgrex.query!(conn, sql, [])
  defp session(conn, zone), do: sql!(conn, "SET TIME ZONE '#{zone}'")

  defp fill(conn) do
    sql!(
      conn,
      "CREATE TEMP TABLE clock_spans(id INTEGER, starts DATE, ends DATE, " <>
        "ended TIMESTAMPTZ, stored TIMESTAMP, wall TIMESTAMP)"
    )

    for {{starts, ends, _hours}, id} <- Enum.with_index(@days, 1) do
      # `ended` and `stored` hold the instant at which `ends` starts in Denver.
      sql!(
        conn,
        "INSERT INTO clock_spans VALUES (#{id}, '#{starts}', '#{ends}', " <>
          "TIMESTAMP '#{ends}' AT TIME ZONE 'America/Denver', " <>
          "(TIMESTAMP '#{ends}' AT TIME ZONE 'America/Denver') AT TIME ZONE 'UTC', '#{ends}')"
      )
    end
  end

  defp domain do
    columns =
      @column_types
      |> Map.new(fn {name, type} -> {name, %{type: type}} end)
      |> put_in([:stored, :storage], :naive_utc)

    %{
      name: "Spans",
      source: %{
        source_table: "clock_spans",
        primary_key: :id,
        fields: Map.keys(columns),
        redact_fields: [],
        columns: columns,
        associations: %{}
      },
      schemas: %{},
      joins: %{}
    }
  end

  defp query(conn, expression, zone) do
    query =
      domain()
      |> Selecto.configure!(Selecto.Runtime.Context.new(Adapter, conn), adapter: Adapter)
      |> Selecto.select(["id", {:computed_value, expression}])
      |> Selecto.order_by(["id"])

    if zone, do: Selecto.timezone(query, zone), else: query
  end

  defp values(query) do
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query, analyze_complexity: false)
    Enum.map(rows, fn [_id, value] -> value && number(value) end)
  end

  defp number(%Decimal{} = value), do: value |> Decimal.to_float() |> Float.round(6)
  defp number(value), do: Float.round(value / 1, 6)

  defp hours(from, to), do: ["hours_between", from, to]
  defp field(name), do: ["field", name]
  defp day(text), do: ["cast", ["literal", text, "string"], "date"]

  test "a day of a clock change has 23 or 25 hours in the query's zone", %{conn: conn} do
    denver = for {_starts, _ends, hours} <- @days, do: hours / 1

    for session <- ["UTC", "Asia/Tokyo", "America/Denver"] do
      session(conn, session)

      for to <- [field("ends"), field("ended"), field("stored"), field("wall")] do
        assert {session, to, values(query(conn, hours(field("starts"), to), "America/Denver"))} ==
                 {session, to, denver}
      end

      days = ["fractional_days_between", field("starts"), field("ends")]

      assert values(query(conn, days, "America/Denver")) ==
               Enum.map(denver, &Float.round(&1 / 24, 6))
    end
  end

  test "UTC as the query's zone has no clock change, whatever the session", %{conn: conn} do
    plain = [24.0, 24.0, 24.0, -24.0, 24.0]

    for session <- ["UTC", "America/Denver"] do
      session(conn, session)
      assert values(query(conn, hours(field("starts"), field("ends")), "UTC")) == plain
    end
  end

  test "without a zone on the query the session's zone holds", %{conn: conn} do
    expression = hours(field("starts"), field("ends"))
    session(conn, "UTC")
    assert values(query(conn, expression, nil)) == [24.0, 24.0, 24.0, -24.0, 24.0]
    session(conn, "America/Denver")
    assert values(query(conn, expression, nil)) == [24.0, 23.0, 25.0, -25.0, 24.0]
  end

  test "the host's zone goes before the session's", %{conn: conn} do
    session(conn, "UTC")
    query = query(conn, hours(field("starts"), field("ends")), nil)

    assert {:ok, {rows, _columns, _aliases}} =
             Selecto.execute(query,
               analyze_complexity: false,
               default_timezone: "America/Denver"
             )

    assert Enum.map(rows, fn [_id, value] -> number(value) end) == [24.0, 23.0, 25.0, -25.0, 24.0]
  end

  # In Havana the clock went from 00:00 to 01:00 on 2025-03-09, and from 01:00
  # to 00:00 on 2025-11-02. Samoa had no 2011-12-30.
  test "a day starts at its first midnight, or with the change that skips it", %{conn: conn} do
    for session <- ["UTC", "America/Havana"],
        {zone, from, to, hours} <- [
          {"America/Havana", "2025-03-08", "2025-03-09", 24.0},
          {"America/Havana", "2025-03-09", "2025-03-10", 23.0},
          {"America/Havana", "2025-11-01", "2025-11-02", 24.0},
          {"America/Havana", "2025-11-02", "2025-11-03", 25.0},
          {"Pacific/Apia", "2011-12-29", "2011-12-31", 24.0}
        ] do
      session(conn, session)

      assert {from, values(query(conn, hours(day(from), day(to)), zone))} ==
               {from, List.duplicate(hours, 5)}
    end
  end

  test "a missing end counts to the read clock", %{conn: conn} do
    sql!(conn, "UPDATE clock_spans SET ends = NULL, ended = NULL, stored = NULL WHERE id = 2")
    session(conn, "Asia/Tokyo")

    for to <- ["ends", "ended", "stored"], clock <- ["2026-03-09", "2026-03-09T06:00:00Z"] do
      query =
        conn
        |> query(
          hours(field("starts"), ["temporal_coalesce", field(to), ["now"]]),
          "America/Denver"
        )
        |> Selecto.as_of(clock)

      assert {to, clock, values(query)} == {to, clock, [24.0, 23.0, 25.0, -25.0, 24.0]}
    end
  end

  test "a date may come from a list of values", %{conn: conn} do
    session(conn, "Asia/Tokyo")
    first = ["coalesce", field("starts"), day("2000-01-01")]

    for last <- [
          ["case", [{"id", 0}, day("2000-01-01")], ["else", field("ends")]],
          ["temporal_coalesce", field("ends"), field("ended")]
        ] do
      assert values(query(conn, hours(first, last), "America/Denver")) ==
               [24.0, 23.0, 25.0, -25.0, 24.0]
    end
  end

  test "a filter takes the same hours", %{conn: conn} do
    expression = {:computed_value, hours(field("starts"), field("ends"))}
    session(conn, "UTC")

    query =
      conn
      |> query(hours(field("starts"), field("ends")), "America/Denver")
      |> Selecto.filter({expression, 25})

    assert values(query) == [25.0]
  end

  # In Havana the clock went from 01:00 back to 00:00 on 2025-11-02.
  test "a day beside an instant starts at its first midnight", %{conn: conn} do
    sql!(conn, "DELETE FROM clock_spans")

    for {id, starts, moment} <- [
          {1, "2025-11-01", "2025-11-02 03:59:59"},
          {2, "2025-11-02", "2025-11-02 04:30:00"},
          {3, "2025-11-03", "2025-11-02 05:30:00"}
        ] do
      sql!(
        conn,
        "INSERT INTO clock_spans (id, starts, ended, stored) VALUES (#{id}, '#{starts}', " <>
          "TIMESTAMP '#{moment}' AT TIME ZONE 'UTC', '#{moment}')"
      )
    end

    ids = fn filter, zone ->
      query = conn |> query(["literal", 1, "integer"], zone) |> Selecto.filter(filter)
      assert {:ok, {rows, _, _}} = Selecto.execute(query, analyze_complexity: false)
      Enum.map(rows, &hd/1)
    end

    for {session, zone} <- [{"Asia/Tokyo", "America/Havana"}, {"America/Havana", nil}],
        column = "ended",
        {condition, wanted} <- [
          {{:gte, "2025-11-02"}, [2, 3]},
          {{:gte, ~D[2025-11-02]}, [2, 3]},
          {{:lt, "2025-11-02"}, [1]},
          {{:gte, "2025-11-01"}, [1, 2, 3]},
          # A time of day is the later of the two.
          {{:gte, "2025-11-02 00:00:00"}, [3]}
        ] do
      session(conn, session)
      name = {session, zone, column, condition}
      assert {name, ids.({column, condition}, zone)} == {name, wanted}
    end
  end
end
