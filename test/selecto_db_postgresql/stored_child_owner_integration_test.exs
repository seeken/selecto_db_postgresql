defmodule SelectoDBPostgreSQL.StoredChildOwnerIntegrationTest do
  @moduledoc """
  A nested child that names no tenant is another tenant's when its parent is.
  Such a child, and whatever hangs on it, answers as a missing one does: it is
  not read, so no rule tells what it stores.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup_all do
    schema = "selecto_stored_child_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    sql(admin, "CREATE SCHEMA #{schema}")

    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    sql(db, "CREATE TABLE orders (id int PRIMARY KEY, tenant_id int, note text)")

    for {table, key, parent} <- [{"lines", "order_id", "orders"}, {"parts", "line_id", "lines"}] do
      sql(
        db,
        "CREATE TABLE #{table} (id int PRIMARY KEY, #{key} int REFERENCES #{parent}(id), " <>
          "amount int, note text)"
      )
    end

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      sql(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    %{db: db}
  end

  setup %{db: db}, do: reset(db)

  # Order 1 is tenant 7's and order 2 is tenant 8's. Lines and parts name no
  # tenant: only their parents tell whose they are.
  @orders "INSERT INTO orders VALUES (1, 7, 'old'), (2, 8, 'old')"
  @lines "INSERT INTO lines VALUES (1, 1, 5, 'old'), (20, 2, 0, 'old'), (21, 2, 5, 'old')"
  @parts "INSERT INTO parts VALUES (1, 1, 5, 'old'), (30, 20, 0, 'old'), (31, 20, 5, 'old')"

  for mode <- [:delta, :full_set], rows <- [[], [min_items: 1]] do
    @tag mode: mode, rows: rows
    test "a #{mode} finds another order's line no more than a missing one, #{inspect(rows)}",
         %{db: db} = tags do
      domain = orders(lines(parts: false, rows: tags.rows))
      before = stored(db)

      assert {:ok, _result} = update(db, domain, given(tags.mode, 1))
      reset(db)

      # Line 20 breaks the rule and line 21 meets it.
      [missing | others] =
        for id <- [99, 20, 21] do
          assert {:error, error} = update(db, domain, given(tags.mode, id))
          assert stored(db) == before
          {error.type, error.message, error.details}
        end

      assert others == [missing, missing]
    end
  end

  test "a part is not read through another order's line", %{db: db} do
    domain = orders(lines(parts: true, rules: false))
    before = stored(db)
    part = &%{"mode" => "delta", "update" => [%{"id" => &1, "note" => "new"}]}

    line =
      &%{"mode" => "delta", "update" => [%{"id" => &1, "note" => "new", "parts" => part.(&2)}]}

    assert {:ok, _result} = update(db, domain, line.(1, 1))
    reset(db)

    [missing | others] =
      for {line_id, part_id} <- [{99, 99}, {20, 30}, {20, 31}, {20, 99}] do
        assert {:error, error} = update(db, domain, line.(line_id, part_id))
        assert stored(db) == before
        {error.type, error.message, error.details}
      end

    assert Enum.uniq(others) == [missing]
  end

  defp given(:delta, id),
    do: %{"mode" => "delta", "update" => [%{"id" => id, "note" => "new"}]}

  defp given(:full_set, id), do: [%{"id" => id, "note" => "new"}]

  defp update(db, domain, lines) do
    domain
    |> SelectoUpdato.new()
    |> SelectoUpdato.update(%{"note" => "new", "lines" => lines})
    |> SelectoUpdato.filter({"id", 1})
    |> SelectoUpdato.execute(
      domain
      |> Selecto.configure!(db, adapter: Adapter)
      |> Selecto.with_tenant(7)
    )
  end

  defp stored(db) do
    for table <- ~w(orders lines parts), do: sql(db, "SELECT * FROM #{table} ORDER BY id")
  end

  defp reset(db) do
    for table <- ~w(parts lines orders), do: sql(db, "DELETE FROM #{table}")
    for statement <- [@orders, @lines, @parts], do: sql(db, statement)
    :ok
  end

  defp sql(db, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(db, statement, [], [])
    rows
  end

  defp orders(lines) do
    "orders"
    |> domain(tenant_id: :integer, note: :string)
    |> put_in([:source, :tenant_field], :tenant_id)
    |> put_in([:writes, :relationships], %{lines: lines})
  end

  defp lines(opts) do
    lines = domain("lines", order_id: :integer, amount: :integer, note: :string)
    lines = if Keyword.get(opts, :rules, true), do: rule(lines), else: lines

    lines =
      if opts[:parts] do
        parts = rule(domain("parts", line_id: :integer, amount: :integer, note: :string))
        put_in(lines, [:writes, :relationships], %{parts: owned(parts, :line_id)})
      else
        lines
      end

    lines |> owned(:order_id) |> Map.merge(Map.new(Keyword.get(opts, :rows, [])))
  end

  defp owned(domain, key) do
    %{
      writable: true,
      cardinality: :many,
      ownership: :owned,
      allowed_ops: [:insert, :update, :delete],
      domain: domain,
      child_key: key,
      parent_key: :id,
      strategy: :sync,
      identity_fields: [:id],
      delete_missing: true,
      write: %{modes: [:full_set, :delta], create: true, update: true, delete: true}
    }
  end

  defp rule(domain) do
    Map.put(domain, :rules, %{
      schema: "selecto.data_rules.v1",
      normalizers: %{},
      definitions: %{positive: %{version: 1, test: %{op: "number.gt", bound: "0"}}},
      bindings: %{
        positive: %{
          subject: %{scope: :candidate, path: [:amount]},
          operations: [:insert, :update],
          rule: %{id: :positive, version: 1}
        }
      }
    })
  end

  defp domain(table, columns) do
    columns = [{:id, :integer} | columns]

    %{
      name: table,
      source: %{
        source_table: table,
        primary_key: :id,
        fields: Keyword.keys(columns),
        redact_fields: [],
        columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          delete: %{enabled: true}
        },
        fields:
          Map.new(columns, fn {name, _type} ->
            {name, %{insertable: true, updatable: name != :id}}
          end)
      }
    }
  end
end
