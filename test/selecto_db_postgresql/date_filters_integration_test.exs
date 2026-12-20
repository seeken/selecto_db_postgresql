defmodule SelectoDBPostgreSQL.DateFiltersIntegrationTest do
  @moduledoc """
  A date column is compared with a date given as text, in reads as in writes.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup do
    {:ok, connection} =
      ConnectionOptions.options() |> Keyword.put(:pool_size, 1) |> Adapter.connect()

    for statement <- [
          "CREATE TEMP TABLE date_filters (id int PRIMARY KEY, day date, touched int DEFAULT 0)",
          "INSERT INTO date_filters VALUES (1, '2026-01-11'), (2, '2026-01-12'), (3, '2026-01-13')"
        ],
        do: {:ok, _result} = Adapter.execute(connection, statement, [], [])

    columns = %{
      id: %{type: :integer},
      day: %{type: :date},
      touched: %{type: :integer, write: %{updatable: true}}
    }

    query =
      %{
        name: "Date filters",
        source: %{
          source_table: "date_filters",
          primary_key: :id,
          fields: Map.keys(columns),
          redact_fields: [],
          columns: columns,
          associations: %{}
        },
        schemas: %{},
        joins: %{},
        writes: %{operations: %{update: %{enabled: true, bulk: true}}}
      }
      |> Selecto.configure!(connection, adapter: Adapter)

    %{connection: connection, query: query}
  end

  test "text is the date that it names", ctx do
    for {comparison, ids} <- [
          {"2026-01-12", [2]},
          {{:>=, "2026-01-12"}, [2, 3]},
          {{:<, "2026-01-12"}, [1]},
          {{:!=, "2026-01-12"}, [1, 3]},
          {{:in, ["2026-01-12", "2026-01-13"]}, [2, 3]},
          {{:not_in, ["2026-01-12"]}, [1, 3]},
          {{:between, "2026-01-11", "2026-01-13"}, [1, 2]}
        ],
        query <- [ctx.query, Selecto.timezone(ctx.query, "Asia/Tokyo")] do
      query = Selecto.filter(query, {"day", comparison})

      assert {:ok, {rows, _columns, _aliases}} =
               query |> Selecto.select(["id"]) |> Selecto.order_by(["id"]) |> Selecto.execute()

      assert {comparison, List.flatten(rows)} == {comparison, ids}
      assert {comparison, update(ctx.connection, query)} == {comparison, ids}
    end
  end

  test "text with a time is refused, not cut to its date", ctx do
    for text <- ["2026-01-12 00:00:00", "2026-01-12T07:00:00Z", "2026-01-12x"] do
      assert {:error, %Selecto.Error{type: :validation_error, details: %{type: :date}}} =
               ctx.query
               |> Selecto.select(["id"])
               |> Selecto.filter({"day", text})
               |> Selecto.execute()
    end
  end

  # The rows that an update with the query's filter changed.
  defp update(connection, query) do
    assert {:ok, _result} =
             query.domain
             |> SelectoUpdato.new(adapter: Adapter, connection: connection)
             |> SelectoUpdato.update(%{touched: 1})
             |> SelectoUpdato.enforce_query(query)
             |> SelectoUpdato.expected_cardinality(:many)
             |> SelectoUpdato.execute(query)

    {:ok, %{rows: rows}} =
      Adapter.execute(
        connection,
        "UPDATE date_filters SET touched = 0 WHERE touched = 1 RETURNING id",
        [],
        []
      )

    rows |> List.flatten() |> Enum.sort()
  end
end
