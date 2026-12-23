defmodule SelectoDBPostgreSQL.SharedKeyReferenceIntegrationTest do
  @moduledoc """
  A profile has the key of its user. Such a key names no other tenant's user, but
  the user may be missing, as either row can be the first.

  User 1 is tenant 7's, user 2 tenant 8's and user 3 tenant 9's.
  """
  use ExUnit.Case, async: false

  alias Selecto.Tenant
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @writes [:insert, :upsert, :multi, :nested]

  setup do
    schema = "selecto_shared_key_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    sql(admin, "CREATE SCHEMA #{schema}")

    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    for statement <- [
          "CREATE TABLE users (id integer PRIMARY KEY, tenant_id integer)",
          "CREATE TABLE teams (id integer PRIMARY KEY, tenant_id integer)",
          "CREATE TABLE profiles (id integer PRIMARY KEY, tenant_id integer, team_id integer, " <>
            "bio VARCHAR(20), UNIQUE (tenant_id, id))",
          "INSERT INTO users VALUES (1, 7), (2, 8), (3, 9)",
          "CREATE TABLE tenant_users (id integer, tenant_id integer, PRIMARY KEY (tenant_id, id))",
          "INSERT INTO tenant_users VALUES (5, 8)"
        ],
        do: sql(db, statement)

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      sql(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    %{db: db}
  end

  @seven {"tenant_id", 7}

  test "a profile takes the key of its own tenant's user or of none", %{db: db} do
    bind = &Selecto.with_tenant(&1, %{tenant_id: 7, tenant_field: "tenant_id"})

    for {limit, engine, allowed} <- [
          {:none, & &1, [1, 2, 3, 5]},
          {:bound, bind, [1, 5]},
          {:host_filter, &Tenant.host_filter(&1, @seven), [1, 5]},
          {:required, &Tenant.require_tenant_filter(&1, @seven), [1, 5]},
          {:several, &Tenant.host_filter(&1, {"tenant_id", {:in, [7, 9]}}), [1, 3, 5]}
        ],
        write <- @writes,
        limit == :bound or write != :upsert,
        id <- [1, 2, 3, 5] do
      sql(db, "DELETE FROM profiles")
      profile = %{"id" => id, "tenant_id" => 7, "bio" => "new"}
      engine = profiles() |> Selecto.configure!(db, adapter: Adapter) |> engine.()

      result =
        case write(write, profile, engine) do
          {:ok, _result} -> :ok
          {:error, error} -> error.type
          {:error, _step, error, _changes} -> error.type
        end

      expected = if id in allowed, do: :ok, else: :cardinality_mismatch
      assert {limit, write, id, result} == {limit, write, id, expected}

      stored = if expected == :ok, do: [[id]], else: []
      assert {limit, write, id, sql(db, "SELECT id FROM profiles")} == {limit, write, id, stored}
    end
  end

  # Tenant 8 has a user 5, and tenant 7 may have one too.
  test "a pair of tenant columns gives each tenant its own rows of the key", %{db: db} do
    pair = %{source_scope_key: :tenant_id, target_scope_key: :tenant_id}
    profile = %{"id" => 5, "tenant_id" => 7, "bio" => "new"}

    for {authored, expected} <- [{pair, :ok}, {%{}, :error}] do
      domain =
        profiles()
        |> put_in([:schemas, :users, :source_table], "tenant_users")
        |> update_in([:source, :associations, :user], &Map.merge(&1, authored))

      engine = domain |> Selecto.configure!(db, adapter: Adapter) |> Selecto.with_tenant(7)
      assert {authored, elem(write(:insert, profile, engine, domain), 0)} == {authored, expected}
      sql(db, "DELETE FROM profiles")
    end
  end

  defp write(write, profile, engine, domain \\ profiles())

  defp write(:insert, profile, engine, domain) do
    domain
    |> SelectoUpdato.new()
    |> SelectoUpdato.insert(profile)
    |> SelectoUpdato.execute(engine)
  end

  defp write(:upsert, profile, engine, _domain) do
    profiles()
    |> SelectoUpdato.new()
    |> SelectoUpdato.upsert(profile)
    |> SelectoUpdato.conflict_target([:tenant_id, :id])
    |> SelectoUpdato.execute(engine)
  end

  defp write(:multi, profile, engine, _domain) do
    SelectoUpdato.multi()
    |> SelectoUpdato.multi_insert(:profile, profiles(), profile)
    |> SelectoUpdato.run(engine)
  end

  # The profile is a row of a graph, below its team.
  defp write(:nested, profile, engine, _domain) do
    relationship = %{
      writable: true,
      cardinality: :many,
      ownership: :owned,
      allowed_ops: [:insert],
      domain:
        profiles()
        |> put_in([:source, :columns, :team_id], %{type: :integer})
        |> update_in([:source, :fields], &[:team_id | &1])
        |> put_in([:writes, :fields, :team_id], %{insertable: true, updatable: true}),
      child_key: :team_id,
      parent_key: :id,
      strategy: :sync,
      identity_fields: [:id],
      write: %{modes: [:delta], create: true}
    }

    sql(engine.connection, "DELETE FROM teams")

    "teams"
    |> domain(tenant_id: :integer)
    |> put_in([:writes, :relationships], %{profiles: relationship})
    |> SelectoUpdato.new()
    |> SelectoUpdato.insert(%{
      "id" => 1,
      "tenant_id" => 7,
      "profiles" => %{"mode" => "delta", "create" => [profile]}
    })
    |> SelectoUpdato.execute(engine)
  end

  defp sql(db, statement) do
    {:ok, result} = Adapter.execute(db, statement, [], [])
    result.rows
  end

  defp profiles do
    user = %{
      queryable: :users,
      field: :user,
      owner_key: :id,
      related_key: :id,
      cardinality: :one
    }

    "profiles"
    |> domain(tenant_id: :integer, bio: :string)
    |> Map.put(:schemas, %{users: source("users", id: :integer, tenant_id: :integer)})
    |> put_in([:source, :associations], %{user: user})
  end

  defp domain(table, columns) do
    columns = [{:id, :integer} | columns]

    %{
      name: table,
      source: source(table, columns),
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: [[:tenant_id, :id]]}
        },
        fields:
          Map.new(columns, fn {name, _type} ->
            {name, %{insertable: true, updatable: name != :id}}
          end)
      }
    }
  end

  defp source(table, columns) do
    %{
      source_table: table,
      primary_key: :id,
      tenant_field: :tenant_id,
      fields: Keyword.keys(columns),
      redact_fields: [],
      columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
      associations: %{}
    }
  end
end
