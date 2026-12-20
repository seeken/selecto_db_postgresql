defmodule SelectoDBPostgreSQL.FilterTimesIntegrationTest do
  @moduledoc """
  Updates, deletes and the host's filters choose the rows that a read of the same
  filter shows, whatever zone the session, the host or the caller has.
  """
  use ExUnit.Case, async: false

  alias Selecto.Expr
  alias Selecto.SQL.TypedParam
  alias Selecto.Write.RecordRequest
  alias SelectoDBPostgreSQL.Adapter, as: Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @rows [
    {1, "2026-01-12T00:00:00"},
    {2, "2026-01-12T07:00:00"},
    {3, "2026-01-11T15:00:00"},
    # Two in each pass of the hour that Denver repeats, and one between two seconds.
    {4, "2026-11-01T07:15:00"},
    {5, "2026-11-01T07:45:00"},
    {6, "2026-11-01T08:15:00"},
    {7, "2026-11-01T08:45:00"},
    {8, "2026-11-01T08:45:00.250"}
  ]
  @fields ~w(paid_at created_at seconds millis)
  @tokyo DateTime.from_naive!(~N[2026-01-12 00:00:00], "Asia/Tokyo", Tzdata.TimeZoneDatabase)

  for session <- ["UTC", "America/Denver"], zone <- [nil, "UTC", "Asia/Tokyo"] do
    describe "session in #{session}, query in #{zone || "no zone"}" do
      @describetag session: session, zone: zone

      setup %{session: session, zone: zone} do
        connection = open(session)
        host = configure(connection, %{})
        query = if zone, do: Selecto.timezone(host, zone), else: host
        %{connection: connection, host: host, query: query, effective: zone || session}
      end

      test "updates and deletes change the rows that the filter reads", ctx do
        for field <- @fields,
            {name, value} <- values(),
            # The column holds whole seconds: a part of one is refused.
            field != "seconds" or name not in [:fraction, :naive],
            filter <- filters(field, value) do
          query = Selecto.filter(ctx.query, filter)
          shown = read(query)

          for operation <- [:update, :delete] do
            assert {name, filter, operation, write(ctx, operation, query)} ==
                     {name, filter, operation, shown}
          end
        end
      end

      test "a time with a part of a second is refused on a column of seconds", ctx do
        for name <- [:fraction, :naive], filter <- filters("seconds", values()[name]) do
          assert {name, filter, {:error, %Selecto.Error{}}} =
                   {name, filter,
                    ctx.query
                    |> Selecto.filter(filter)
                    |> Selecto.select(["id"])
                    |> Selecto.execute()}
        end
      end

      test "a value without an offset is read in the effective zone", ctx do
        for {field, zone} <- [
              {"paid_at", ctx.effective},
              {"seconds", ctx.effective},
              {"millis", ctx.effective},
              # Without a zone of its own, the column is compared with stored UTC.
              {"created_at", "Etc/UTC"}
            ],
            value <- [
              "2026-01-12",
              "2026-01-12 00:00:00",
              ~D[2026-01-12],
              ~N[2026-01-12 00:00:00]
            ] do
          id = %{"UTC" => 1, "Etc/UTC" => 1, "America/Denver" => 2, "Asia/Tokyo" => 3}[zone]
          query = Selecto.filter(ctx.query, {field, value})
          assert {field, value, read(query)} == {field, value, [id]}
          assert {field, value, write(ctx, :update, query)} == {field, value, [id]}
        end
      end

      test "the caller's zone does not move the host's filters", ctx do
        for field <- @fields, value <- ["2026-01-12", ~N[2026-01-12 00:00:00]] do
          filter = {field, value}
          shown = ctx.host |> Selecto.filter(filter) |> read()
          required = configure(ctx.connection, %{required_filters: [filter]})
          required = if ctx.zone, do: Selecto.timezone(required, ctx.zone), else: required

          for query <- [
                required,
                Selecto.Tenant.host_filter(ctx.query, [filter]),
                Selecto.Tenant.require_tenant_filter(ctx.query, filter)
              ] do
            assert {filter, read(query)} == {filter, shown}
            assert {filter, write(ctx, :update, query)} == {filter, shown}
          end
        end
      end
    end
  end

  # The domain declares only a utc_datetime, so nothing says that the column has no zone.
  for session <- ["UTC", "America/Denver"], type <- ["timestamp"] do
    describe "session in #{session}, undeclared #{type}" do
      @describetag session: session, type: type

      setup %{session: session, type: type} do
        connection = open(session, type)
        %{connection: connection, host: configure(connection, %{})}
      end

      test "updates and deletes change the rows that the filter reads", ctx do
        for zone <- [nil, "Asia/Tokyo"],
            {name, value} <- values(),
            filter <- filters("paid_at", value) do
          query = Selecto.filter(ctx.host, filter)
          shown = read(query, host_zone(zone))

          for operation <- [:update, :delete] do
            assert {name, zone, filter, operation, write(ctx, operation, query, host_zone(zone))} ==
                     {name, zone, filter, operation, shown}
          end
        end
      end

      test "a prepared write loads the row that its filter reads", ctx do
        reading = %TypedParam{value: ~N[2026-01-12 00:00:00], cast: :session_instant}

        request = %RecordRequest{
          operation: :update,
          relation: "pg_temp.filter_times",
          predicate: {:in, {:field, :paid_at}, [{:literal, reading}]},
          fields: ["id"]
        }

        id = if ctx.session == "UTC", do: 1, else: 2

        assert {:ok, %{values: %{"id" => ^id}}} =
                 Adapter.load_record_state(ctx.connection, request)
      end

      test "a value without an offset is read in the effective zone", ctx do
        for zone <- [nil, "Asia/Tokyo"], value <- ["2026-01-12", ~N[2026-01-12 00:00:00]] do
          first =
            %{"UTC" => [1, 2], "America/Denver" => [2], "Asia/Tokyo" => [1, 2, 3]}[
              zone || ctx.session
            ]

          query =
            Selecto.filter(ctx.host, [{"paid_at", {:>=, value}}, {"paid_at", {:<, "2026-02-01"}}])

          assert {zone, value, read(query, host_zone(zone))} == {zone, value, first}

          assert {zone, value, write(ctx, :delete, query, host_zone(zone))} ==
                   {zone, value, first}

          same = %{"UTC" => 1, "America/Denver" => 2, "Asia/Tokyo" => 3}[zone || ctx.session]
          typed = ["literal", to_string(value), "utc_datetime"]

          for nullif <- [
                Expr.nullif("paid_at", Expr.lit(value)),
                {:computed_value, ["nullif", ["field", "paid_at"], typed]},
                {:nullif, ["paid_at", {:computed_value, typed}]}
              ] do
            query = Selecto.filter(ctx.host, {nullif, nil})

            assert {zone, nullif, read(query, host_zone(zone))} == {zone, nullif, [same]}
          end
        end
      end
    end
  end

  defp values do
    [
      date: "2026-01-12",
      reading: "2026-01-12 00:00:00",
      repeated: "2026-11-01 01:30:00",
      fraction: "2026-11-01T08:45:00.100Z",
      offset: "2026-01-12T00:00:00+09:00",
      datetime: @tokyo,
      naive: ~N[2026-11-01 08:45:00.250000],
      day: ~D[2026-11-01]
    ]
  end

  defp filters(field, value) do
    Enum.map([:=, :!=, :<, :<=, :>, :>=], &{field, {&1, value}}) ++
      [
        {field, {:in, [value, "2026-01-12T07:00:00Z"]}},
        {field, {:between, "2026-01-11", value}},
        {:not, {field, {:<, value}}},
        {:or, [{field, value}, {:and, [{field, {:>, value}}, {"id", {:<, 8}}]}]}
      ]
  end

  defp host_zone(nil), do: []
  defp host_zone(zone), do: [default_timezone: zone]

  defp read(query, opts \\ []) do
    assert {:ok, {rows, _columns, _aliases}} =
             query |> Selecto.select(["id"]) |> Selecto.order_by(["id"]) |> Selecto.execute(opts)

    List.flatten(rows)
  end

  # The rows that the write changed.
  defp write(ctx, operation, query, opts \\ []) do
    write = SelectoUpdato.new(query.domain, adapter: Adapter, connection: ctx.connection)

    write =
      if operation == :update,
        do: SelectoUpdato.update(write, %{touched: 1}),
        else: SelectoUpdato.delete(write)

    write
    |> SelectoUpdato.enforce_query(query)
    |> SelectoUpdato.expected_cardinality(:many)
    |> SelectoUpdato.execute(query, opts)

    if operation == :update do
      changed = sql(ctx.connection, "SELECT id FROM filter_times WHERE touched = 1 ORDER BY id")
      sql(ctx.connection, "UPDATE filter_times SET touched = 0")
      List.flatten(changed)
    else
      left = sql(ctx.connection, "SELECT id FROM filter_times")
      sql(ctx.connection, "DELETE FROM filter_times")
      fill(ctx.connection)
      Enum.map(@rows, &elem(&1, 0)) -- List.flatten(left)
    end
  end

  defp fill(connection) do
    rows =
      Enum.map_join(@rows, ", ", fn {id, text} ->
        {:ok, instant, 0} = DateTime.from_iso8601(text <> "Z")

        "(#{id}, '#{text}Z', '#{text}', #{DateTime.to_unix(instant)}, " <>
          "#{DateTime.to_unix(instant, :millisecond)}, 0)"
      end)

    sql(connection, "INSERT INTO filter_times VALUES " <> rows)
  end

  defp open(session, type \\ "timestamptz") do
    {:ok, connection} =
      ConnectionOptions.options() |> Keyword.put(:pool_size, 1) |> Adapter.connect()

    sql(connection, "SET TimeZone = '#{session}'")

    sql(
      connection,
      "CREATE TEMP TABLE filter_times (id int PRIMARY KEY, paid_at #{type}, " <>
        "created_at timestamp, seconds bigint, millis bigint, touched int)"
    )

    fill(connection)
    connection
  end

  defp sql(connection, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(connection, statement, [], [])
    rows
  end

  defp configure(connection, extra) do
    epoch = &%{type: :integer, presentation_type: :utc_datetime, datetime_storage: &1}

    columns = %{
      id: %{type: :integer},
      paid_at: %{type: :utc_datetime},
      created_at: %{type: :utc_datetime, storage: :naive_utc},
      seconds: epoch.(:unix_seconds),
      millis: epoch.(:unix_milliseconds),
      touched: %{type: :integer, write: %{updatable: true}}
    }

    %{
      name: "Filter times",
      source: %{
        source_table: "filter_times",
        primary_key: :id,
        fields: Map.keys(columns),
        redact_fields: [],
        columns: columns,
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          update: %{enabled: true, bulk: true},
          delete: %{enabled: true, bulk: true}
        }
      }
    }
    |> Map.merge(extra)
    |> Selecto.configure!(connection, adapter: Adapter)
  end
end
