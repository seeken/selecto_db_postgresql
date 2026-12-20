defmodule SelectoDBPostgreSQL.AssignedTimesIntegrationTest do
  @moduledoc """
  A date or time that a write assigns is stored as the same instant in every
  session, and a filter with the same value finds the row again.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @instant ~U[2026-01-12 03:00:00Z]
  @tokyo DateTime.from_naive!(~N[2026-01-12 12:00:00], "Asia/Tokyo", Tzdata.TimeZoneDatabase)
  @fields ~w(paid_at created_at seconds millis)a
  @operations [:insert, :update, :upsert_new, :upsert_old, :child]

  for session <- ["UTC", "America/Denver", "Asia/Tokyo"] do
    describe "session in #{session}" do
      @describetag session: session

      setup %{session: session}, do: %{connection: open(session)}

      test "a value with an offset keeps its instant", %{connection: connection} do
        for field <- @fields,
            operation <- @operations,
            value <- [@instant, @tokyo, "2026-01-12T03:00:00Z", "2026-01-12T12:00:00+09:00"] do
          assert {field, operation, value, write(connection, operation, %{field => value})} ==
                   {field, operation, value, :ok}

          assert {field, operation, value, stored(connection, field)} ==
                   {field, operation, value, @instant}

          assert {field, operation, value, found(connection, field, value)} ==
                   {field, operation, value, [1]}
        end
      end

      test "a value without one is a reading in the session's zone, and stored UTC on a column without a zone",
           %{connection: connection, session: session} do
        in_session =
          @instant
          |> DateTime.to_naive()
          |> DateTime.from_naive!(session, Tzdata.TimeZoneDatabase)
          |> DateTime.shift_zone!("Etc/UTC")

        for field <- @fields,
            operation <- @operations,
            value <- ["2026-01-12 03:00:00", "2026-01-12T03:00:00", ~N[2026-01-12 03:00:00]] do
          expected = if field == :created_at, do: @instant, else: in_session

          assert {field, operation, value, write(connection, operation, %{field => value})} ==
                   {field, operation, value, :ok}

          assert {field, operation, value, stored(connection, field)} ==
                   {field, operation, value, expected}

          assert {field, operation, value, found(connection, field, value)} ==
                   {field, operation, value, [1]}
        end
      end

      test "stored UTC keeps a reading that the session's clock skips", %{connection: connection} do
        for value <- ["2026-03-08 02:30:00", ~N[2026-03-08 02:30:00], ~U[2026-03-08 02:30:00Z]] do
          assert :ok = write(connection, :insert, %{created_at: value})
          assert {value, stored(connection, :created_at)} == {value, ~U[2026-03-08 02:30:00Z]}
        end
      end

      test "the database's clock writes the same instant to both kinds of column", %{
        connection: connection
      } do
        bound = Map.new([:paid_at, :created_at], &{&1, %{mode: :modified_at}})
        domain = domain(%{host_bound_fields: bound, fields: %{id: %{insertable: true}}})
        write = SelectoUpdato.new(domain, adapter: Adapter, connection: connection)
        before = DateTime.utc_now()

        assert {:ok, _result} =
                 write
                 |> SelectoUpdato.insert(%{id: 1})
                 |> SelectoUpdato.execute(configure(domain, connection))

        range = {:between, DateTime.add(before, -60), DateTime.add(before, 60)}

        for field <- [:paid_at, :created_at] do
          assert DateTime.diff(stored(connection, field), before) in -60..60
          assert {field, found(connection, field, range)} == {field, [1]}
        end
      end
    end
  end

  test "the host's default zone reads a value without an offset" do
    connection = open("UTC")

    for {field, expected} <- [
          paid_at: ~U[2026-01-12 10:00:00Z],
          seconds: ~U[2026-01-12 10:00:00Z],
          created_at: @instant
        ] do
      assert :ok =
               write(connection, :insert, %{field => "2026-01-12 03:00:00"},
                 default_timezone: "America/Denver"
               )

      assert {field, stored(connection, field)} == {field, expected}
    end
  end

  test "an epoch column refuses a part of its unit" do
    connection = open("UTC")

    for {field, value, unit} <- [
          {:seconds, ~U[2026-01-12 03:00:00.250Z], "seconds"},
          {:seconds, "2026-01-12 03:00:00.250", "seconds"},
          {:millis, ~U[2026-01-12 03:00:00.250900Z], "milliseconds"},
          {:millis, "2026-01-12 03:00:00.250900", "milliseconds"}
        ] do
      assert {:error, %Selecto.Error{type: :invalid_value, message: message}} =
               connection |> operation(:insert, %{field => value}) |> run(connection, [])

      assert {field, message =~ "whole #{unit}"} == {field, true}
    end

    assert :ok = write(connection, :insert, %{seconds: ~U[2026-01-12 03:00:00.000Z]})
    assert stored(connection, :seconds) == @instant
    assert :ok = write(connection, :insert, %{millis: ~U[2026-01-12 03:00:00.250Z]})
    assert stored(connection, :millis) == ~U[2026-01-12 03:00:00.250Z]
  end

  test "text that is no date or time is refused" do
    connection = open("UTC")

    for field <- @fields, value <- ["soon", "2026-02-30", ""] do
      assert {:error, %Selecto.Error{type: :invalid_value, details: details}} =
               connection |> operation(:insert, %{field => value}) |> run(connection, [])

      assert {field, value, details.field} == {field, value, to_string(field)}
      assert sql(connection, "SELECT id FROM assigned_times") == []
    end
  end

  # Runs the write with nothing but what it needs in the tables.
  defp write(connection, operation, values, opts \\ []) do
    sql(connection, "DELETE FROM assigned_children")
    sql(connection, "DELETE FROM assigned_times")

    if operation in [:update, :upsert_old],
      do: sql(connection, "INSERT INTO assigned_times (id) VALUES (1)")

    with {:ok, _result} <- connection |> operation(operation, values) |> run(connection, opts) do
      if operation == :child,
        do:
          sql(
            connection,
            "UPDATE assigned_times SET " <>
              Enum.map_join(@fields, ", ", &"#{&1} = (SELECT #{&1} FROM assigned_children)")
          )

      :ok
    end
  end

  defp operation(connection, operation, values) do
    write = SelectoUpdato.new(domain(), adapter: Adapter, connection: connection)

    case operation do
      :insert ->
        SelectoUpdato.insert(write, Map.put(values, :id, 1))

      :update ->
        write |> SelectoUpdato.update(values) |> SelectoUpdato.filter({"id", 1})

      upsert when upsert in [:upsert_new, :upsert_old] ->
        write
        |> SelectoUpdato.upsert(Map.put(values, :id, 1))
        |> SelectoUpdato.conflict_target([:id])

      :child ->
        SelectoUpdato.insert(write, %{id: 1, children: [Map.put(values, :id, 1)]})
    end
  end

  defp run(write, connection, opts),
    do: SelectoUpdato.execute(write, configure(domain(), connection), opts)

  defp found(connection, field, value) do
    assert {:ok, {rows, _columns, _aliases}} =
             domain()
             |> configure(connection)
             |> Selecto.select(["id"])
             |> Selecto.filter({to_string(field), value})
             |> Selecto.execute()

    List.flatten(rows)
  end

  defp stored(connection, field) do
    [[value]] = sql(connection, "SELECT #{stored_sql(field)} FROM assigned_times")

    case field do
      :seconds ->
        DateTime.from_unix!(value)

      :millis ->
        value |> DateTime.from_unix!(:millisecond) |> trim()

      _other ->
        value |> NaiveDateTime.from_iso8601!() |> DateTime.from_naive!("Etc/UTC") |> trim()
    end
  end

  defp trim(%DateTime{microsecond: {0, _digits}} = value), do: DateTime.truncate(value, :second)
  defp trim(value), do: value

  defp stored_sql(:paid_at), do: "CAST(paid_at AT TIME ZONE 'UTC' AS VARCHAR)"
  defp stored_sql(:created_at), do: "CAST(created_at AS VARCHAR)"
  defp stored_sql(field), do: to_string(field)

  defp domain(extra \\ %{}) do
    child =
      "assigned_children"
      |> domain(Map.put(columns(), :parent_id, %{type: :integer}))
      |> Map.put(:name, "Assigned children")

    "assigned_times"
    |> domain(columns())
    |> put_in([:writes, :relationships], %{
      children: %{
        writable: true,
        cardinality: :many,
        ownership: :owned,
        allowed_ops: [:insert],
        domain: child,
        child_key: :parent_id,
        parent_key: :id,
        strategy: :sync
      }
    })
    |> Map.update!(:writes, &Map.merge(&1, extra))
  end

  defp domain(table, columns) do
    %{
      name: "Assigned times",
      source: %{
        source_table: table,
        primary_key: :id,
        fields: Map.keys(columns),
        redact_fields: [],
        columns: columns,
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        enabled: true,
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: [[:id]]}
        },
        fields:
          Map.new(columns, fn {name, _} -> {name, %{insertable: true, updatable: name != :id}} end)
      }
    }
  end

  defp columns do
    epoch = &%{type: :integer, presentation_type: :utc_datetime, datetime_storage: &1}

    %{
      id: %{type: :integer},
      paid_at: %{type: :utc_datetime},
      created_at: %{type: :utc_datetime, storage: :naive_utc},
      seconds: epoch.(:unix_seconds),
      millis: epoch.(:unix_milliseconds)
    }
  end

  defp configure(domain, connection),
    do: Selecto.configure!(domain, connection, adapter: Adapter)

  defp open(session) do
    {:ok, connection} =
      ConnectionOptions.options() |> Keyword.put(:pool_size, 1) |> Adapter.connect()

    sql(connection, "SET TimeZone = '#{session}'")

    for {table, parent} <- [{"assigned_times", ""}, {"assigned_children", "parent_id INTEGER, "}] do
      sql(
        connection,
        "CREATE TEMP TABLE #{table} (id INTEGER PRIMARY KEY, #{parent}paid_at TIMESTAMPTZ, " <>
          "created_at TIMESTAMP, seconds BIGINT, millis BIGINT)"
      )
    end

    connection
  end

  defp sql(connection, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(connection, statement, [], [])
    rows
  end
end
