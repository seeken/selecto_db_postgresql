defmodule SelectoDBPostgreSQL.SharedRowsTest do
  @moduledoc """
  A write changes the rows of its root and of the tables that the root owns.

  Order 1 is tenant 1's and order 2 is tenant 2's. Tag 100 is a row of a table that all
  tenants share, first used by order 1. Both orders have it, each by its own row in the
  link table.
  """
  use ExUnit.Case, async: false

  @moduletag :postgres

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @tables ~w(orders tags order_tags lines)

  setup do
    schema = "selecto_shared_rows_#{System.unique_integer([:positive])}"
    admin = connect([])
    sql(admin, "CREATE SCHEMA #{schema}")

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      sql(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    db = connect(parameters: [search_path: schema])

    for statement <- [
          "CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, note TEXT)",
          "CREATE TABLE tags (id INTEGER PRIMARY KEY, first_order_id INTEGER, label TEXT)",
          "CREATE TABLE order_tags (id INTEGER PRIMARY KEY, tenant_id INTEGER, " <>
            "order_id INTEGER, tag_id INTEGER)",
          "CREATE TABLE lines (id INTEGER PRIMARY KEY, tenant_id INTEGER, " <>
            "order_id INTEGER, note TEXT)",
          "INSERT INTO orders VALUES (1, 1, 'old'), (2, 2, 'old')",
          "INSERT INTO tags VALUES (100, 1, 'urgent')",
          "INSERT INTO order_tags VALUES (10, 1, 1, 100), (20, 2, 2, 100)",
          "INSERT INTO lines VALUES (11, 1, 1, 'old'), (21, 2, 2, 'old')"
        ],
        do: sql(db, statement)

    %{db: db}
  end

  @legacy [allowed_ops: [:insert, :update, :delete, :upsert], writable: true]
  @link_delta [write: %{modes: [:link_delta], link: true, unlink: true}]

  for ownership <- [:shared_association, "shared_reference"] do
    test "no write reaches the rows of a #{ownership}", %{db: db} do
      before = rows(db)
      closed = connect([])
      Adapter.disconnect(closed)

      for {policy, tags} <- [
            {@link_delta, %{"mode" => "link_delta", "unlink" => [%{"id" => 100}]}},
            {@link_delta, %{"mode" => "link_delta", "link" => [%{"id" => 101, "label" => "x"}]}},
            {@link_delta, %{"unlink" => [%{"id" => 100}]}},
            {@legacy, %{"mode" => "link_delta", "unlink" => [%{"id" => 100}]}},
            {@legacy, %{"mode" => "delta", "create" => [%{"id" => 101, "label" => "x"}]}},
            {@legacy, %{"mode" => "delta", "update" => [%{"id" => 100, "label" => "x"}]}},
            {@legacy, %{"mode" => "delta", "delete" => [%{"id" => 100}]}},
            {@legacy, [%{"id" => 100, "label" => "x"}]},
            {@legacy, []},
            {[strategy: :sync, delete_missing: true] ++ @legacy, []}
          ],
          tenant <- [1, nil],
          connection <- [db, closed] do
        # A refusal that sends no statement is the same on a closed connection.
        domain = orders(tags: relationship(unquote(ownership), tags(), :first_order_id, policy))

        assert {:error, %{type: :write_operation_not_enabled, details: details}} =
                 update(domain, db, tenant, %{"note" => "new", "tags" => tags}, connection)

        assert %{ownership: :shared_association, path: ["tags"]} = details
        assert {tags, rows(db)} == {tags, before}
      end

      # The control for the closed connection: a permitted write needs it.
      assert {:error, %{type: type}} = update(orders([]), db, 1, %{"note" => "new"}, closed)
      assert type != :write_operation_not_enabled
    end
  end

  test "a shared row below an owned one is not written either", %{db: db} do
    before = rows(db)
    tags = relationship(:shared_association, tags(), :first_order_id, @link_delta)
    lines = put_in(lines(), [:writes, :relationships], %{tags: tags})
    domain = orders(lines: relationship(:owned, lines, :order_id, @legacy))

    assert {:error, %{type: :write_operation_not_enabled}} =
             update(domain, db, 1, %{
               "note" => "new",
               "lines" => [
                 %{"id" => 11, "note" => "x", "tags" => %{"unlink" => [%{"id" => 100}]}}
               ]
             })

    assert rows(db) == before
  end

  test "a link row is added and removed, and nothing else changes", %{db: db} do
    domain =
      orders(tags: relationship(:join_association, order_tags(), :order_id, @link_delta))

    before = rows(db)
    unlink = &%{"note" => "old", "tags" => %{"mode" => "link_delta", "unlink" => [%{"id" => &1}]}}

    # The link of the other tenant's order is out of reach.
    assert {:error, _error} = update(domain, db, 1, unlink.(20))
    assert rows(db) == before

    assert {:ok, _result} = update(domain, db, 1, unlink.(10))
    assert rows(db) == %{before | "order_tags" => [[20, 2, 2, 100]]}

    link = %{"mode" => "link_delta", "link" => [%{"id" => 10, "tag_id" => 100}]}
    assert {:ok, _result} = update(domain, db, 1, %{"note" => "old", "tags" => link})
    assert rows(db) == before
  end

  test "owned rows are written as before", %{db: db} do
    domain = orders(lines: relationship(:owned, lines(), :order_id, @legacy))
    before = rows(db)

    lines = %{
      "mode" => "delta",
      "create" => [%{"id" => 12, "note" => "new"}],
      "delete" => [%{"id" => 11}]
    }

    assert {:ok, _result} = update(domain, db, 1, %{"note" => "old", "lines" => lines})
    assert rows(db) == %{before | "lines" => [[12, 1, 1, "new"], [21, 2, 2, "old"]]}
  end

  defp update(domain, db, tenant, changes, connection \\ nil) do
    engine = Selecto.configure!(domain, db, adapter: Adapter)
    engine = %{engine | connection: connection || db}
    engine = if tenant, do: Selecto.with_tenant(engine, tenant), else: engine

    engine
    |> Selecto.write()
    |> SelectoUpdato.update(changes)
    |> SelectoUpdato.filter({"id", 1})
    |> SelectoUpdato.filter({"tenant_id", 1})
    |> SelectoUpdato.execute(engine)
  end

  defp orders(relationships) do
    "orders"
    |> domain(tenant_id: :integer, note: :string)
    |> put_in([:writes, :relationships], Map.new(relationships))
  end

  defp lines, do: domain("lines", tenant_id: :integer, order_id: :integer, note: :string)

  defp order_tags,
    do: domain("order_tags", tenant_id: :integer, order_id: :integer, tag_id: :integer)

  defp tags do
    "tags"
    |> domain(first_order_id: :integer, label: :string)
    |> put_in([:writes, :scope], %{shared: true})
  end

  defp relationship(ownership, domain, child_key, policy) do
    Map.merge(
      %{
        ownership: ownership,
        cardinality: :many,
        domain: domain,
        parent_key: :id,
        child_key: child_key,
        identity_fields: [:id]
      },
      Map.new(policy)
    )
  end

  defp domain(table, types) do
    columns = Map.new([{:id, :integer} | types], fn {name, type} -> {name, %{type: type}} end)
    enabled = %{enabled: true}

    source = %{
      source_table: table,
      primary_key: :id,
      fields: Map.keys(columns),
      redact_fields: [],
      columns: columns,
      associations: %{}
    }

    tenant? = Keyword.has_key?(types, :tenant_id)

    %{
      name: table,
      source: if(tenant?, do: Map.put(source, :tenant_field, :tenant_id), else: source),
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{insert: enabled, update: enabled, delete: enabled, upsert: enabled},
        fields: Map.new(columns, fn {name, _} -> {name, %{insertable: true, updatable: true}} end)
      }
    }
  end

  defp connect(options) do
    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 1)
      |> Keyword.merge(options)
      |> Adapter.connect()

    db
  end

  defp rows(db), do: Map.new(@tables, &{&1, sql(db, "SELECT * FROM #{&1} ORDER BY id")})

  defp sql(db, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(db, statement, [], [])
    rows
  end
end
