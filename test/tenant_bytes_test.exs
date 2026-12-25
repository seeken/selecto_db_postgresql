Code.require_file("test/support/tenant_bytes_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.TenantBytesTest do
  use ExUnit.Case, async: true

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.TenantBytesCases, database: "postgresql"

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  # A database of its own: the types of an extension are cached for each database.
  setup_all do
    prefix = System.get_env("SELECTO_TEST_DATABASE_PREFIX", "selecto")
    database = "#{prefix}_tenant_bytes_#{System.unique_integer([:positive])}"
    in_admin(~s|CREATE DATABASE "#{database}"|)
    on_exit(fn -> in_admin(~s|DROP DATABASE IF EXISTS "#{database}" WITH (FORCE)|) end)
    %{database: database}
  end

  setup %{database: database} do
    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.merge(
        database: database,
        pool_size: 1,
        parameters: [search_path: "pg_temp, public"]
      )
      |> Adapter.connect()

    %{db: %{adapter: Adapter, connection: connection}}
  end

  defp in_admin(sql) do
    {:ok, admin} = ConnectionOptions.options() |> Keyword.put(:pool_size, 1) |> Adapter.connect()
    {:ok, _} = Adapter.execute(admin, sql, [], [])
    GenServer.stop(admin)
  end

  test "a host's tenant is one of a subquery", %{db: db} do
    for sql <- [
          "CREATE EXTENSION IF NOT EXISTS citext SCHEMA public",
          "CREATE TEMP TABLE tb_rows (id integer PRIMARY KEY, tenant_id citext)",
          "INSERT INTO tb_rows VALUES (1, 'a'), (2, 'A')"
        ],
        do: assert({:ok, _} = Adapter.execute(db.connection, sql, [], []))

    query = numbers("tb_rows", "string") |> Selecto.configure!(db.connection, adapter: Adapter)

    for {filter, ids} <- [
          {{"tenant_id", {:subquery, :in, "SELECT 'a'::citext", []}}, [1]},
          {{"tenant_id", "=", {:subquery, :any, "SELECT 'a'::citext", []}}, [1]},
          {{"tenant_id", "!=", {:subquery, :all, "SELECT 'a'::citext", []}}, []}
        ] do
      assert {:ok, {rows, _, _}} =
               query
               |> Selecto.with_tenant(%{required_filters: [filter]})
               |> Selecto.select(["id"])
               |> Selecto.execute()

      assert {filter, List.flatten(rows)} == {filter, ids}
    end
  end

  # Equal numbers may have different texts.
  test "a number under a type of the host's own compares as a number", %{db: db} do
    for sql <- [
          "CREATE TEMP TABLE tb_numbers (id integer PRIMARY KEY, tenant_id numeric(6, 2), qty integer)",
          "INSERT INTO tb_numbers VALUES (1, 7, 1), (2, 8, 1)"
        ],
        do: assert({:ok, _} = Adapter.execute(db.connection, sql, [], []))

    domain = numbers("tb_numbers", "account_code")

    for filter <- [{"tenant_id", 7}, {"tenant_id", {:in, [7, 9]}}] do
      query =
        domain
        |> Selecto.configure!(db.connection, adapter: Adapter)
        |> Selecto.with_tenant(%{required_filters: [filter]})

      assert {:ok, {[[1]], _, _}} = query |> Selecto.select(["id"]) |> Selecto.execute()

      assert {:ok, %{affected_rows: 1}} =
               query.domain
               |> SelectoUpdato.new()
               |> SelectoUpdato.update(%{"qty" => 2})
               |> SelectoUpdato.filter({"id", 1})
               |> SelectoUpdato.expected_cardinality({:exactly, 1})
               |> SelectoUpdato.execute(query)
    end
  end

  defp numbers(table, type) do
    policies = %{"qty" => %{"insertable" => true, "updatable" => true}}

    columns = %{
      "id" => %{"type" => "integer"},
      "tenant_id" => %{"type" => type},
      "qty" => %{"type" => "integer"}
    }

    document = %{
      "schema_version" => 1,
      "name" => "numbers",
      "source" => %{
        "source_table" => table,
        "primary_key" => "id",
        "tenant_field" => "tenant_id",
        "fields" => Map.keys(columns),
        "columns" => columns,
        "associations" => %{}
      },
      "schemas" => %{},
      "joins" => %{},
      "writes" => %{"operations" => %{"update" => %{"enabled" => true}}, "fields" => policies}
    }

    assert {:ok, domain} = document |> Jason.encode!() |> Selecto.Domain.load_json()
    domain
  end
end
