defmodule SelectoDBPostgreSQL.UpsertDataRulesIntegrationTest do
  @moduledoc """
  An upsert follows the data rules of an insert, of an update and its own, whether
  or not the row is there. A rule that cannot be checked refuses the upsert.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  # A new order and a stored one.
  @ids [9, 1]
  @applying [["insert"], ["update"], ["upsert"], ["insert", "update", "upsert"], []]

  setup_all do
    schema = "selecto_upsert_rules_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    sql(admin, "CREATE SCHEMA #{schema}")

    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    sql(
      db,
      "CREATE TABLE orders (id int PRIMARY KEY, tenant_id int, amount int, UNIQUE (tenant_id, id))"
    )

    sql(db, """
    CREATE TABLE lines (id int PRIMARY KEY, order_id int REFERENCES orders, amount int,
      code text UNIQUE)
    """)

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      sql(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    %{db: db}
  end

  # Order 1 is tenant 7's and order 2 is tenant 8's.
  setup %{db: db} do
    sql(db, "TRUNCATE lines, orders")
    sql(db, "INSERT INTO orders VALUES (1, 7, 5), (2, 8, 5)")
    sql(db, "INSERT INTO lines VALUES (1, 1, 5), (2, 2, 5)")
    :ok
  end

  for operations <- @applying, id <- @ids do
    @tag operations: operations, id: id
    test "rules for #{inspect(operations)} hold an upsert of order #{id}", %{db: db} = tags do
      before = stored(db)
      input = orders(rule("input", tags.operations))

      assert {:error, %{details: %{code: :data_rule_failed}}} =
               upsert(db, input, %{"id" => tags.id, "amount" => -1})

      for scope <- ["candidate", "transaction", "evidence"] do
        assert {:error, %{details: %{code: :upsert_rule_strategy_unsupported}}} =
                 upsert(db, orders(rule(scope, tags.operations)), %{
                   "id" => tags.id,
                   "amount" => 1
                 })
      end

      assert stored(db) == before
      assert {:ok, _} = upsert(db, input, %{"id" => tags.id, "amount" => 1})
    end

    @tag operations: operations, id: id
    test "collection rule for #{inspect(operations)} holds an upsert of its parent #{id}",
         %{db: db} = tags do
      domain =
        orders(rules("candidate", "lines", tags.operations, %{op: "collection.count", max: 2}))

      before = stored(db)

      create = fn ids ->
        lines = %{"mode" => "delta", "create" => for(id <- ids, do: %{"id" => id})}
        upsert(db, domain, %{"id" => tags.id, "amount" => 1, "lines" => lines})
      end

      assert {:error, %{details: %{code: :data_rule_failed}}} = create.([11, 12, 13])
      assert stored(db) == before
      assert {:ok, _} = create.([11])
    end

    @tag operations: operations, id: id
    test "collection rule for #{inspect(operations)} holds the omitted lines of parent #{id}",
         %{db: db} = tags do
      domain =
        orders(rules("candidate", "lines", tags.operations, %{op: "collection.count", min: 2}))

      before = stored(db)

      assert {:error, %{details: %{code: :data_rule_failed}}} =
               upsert(db, domain, %{"id" => tags.id, "amount" => 1})

      assert stored(db) == before
    end
  end

  for operations <- @applying, id <- @ids do
    @tag operations: operations, id: id
    test "rule of a child for #{inspect(operations)} refuses an upsert of line #{id}",
         %{db: db} = tags do
      domain = orders(nil, rule("candidate", tags.operations))
      before = stored(db)
      lines = %{"mode" => "delta", "upsert" => [%{"id" => tags.id, "amount" => 1}]}

      assert {:error, %{details: %{code: :upsert_rule_strategy_unsupported}}} =
               domain
               |> SelectoUpdato.new()
               |> SelectoUpdato.update(%{"amount" => 2, "lines" => lines})
               |> SelectoUpdato.filter({"id", 1})
               |> SelectoUpdato.execute(engine(domain, db))

      assert stored(db) == before
    end
  end

  test "a stored child whose key an input rule changes is refused", %{db: db} do
    sql(db, "INSERT INTO lines VALUES (3, 1, 5, ' a'), (4, 1, 5, 'a')")

    rules =
      "input"
      |> rules("code", ["insert", "update"], %{op: "value.neq", value: "z"})
      |> Map.put(:normalizers, %{
        trim: %{version: 1, steps: [%{op: "text.trim", profile: "ascii_whitespace_v1"}]}
      })
      |> put_in([:bindings, :positive, :normalizer], %{id: :trim, version: 1})

    domain =
      put_in(
        orders(nil, rules),
        [:writes, :relationships, :lines, :domain, :writes, :operations, :upsert],
        %{enabled: true, conflict_targets: [[:code]]}
      )

    put = fn code ->
      line = %{"id" => 9, "code" => code, "amount" => 1}

      domain
      |> SelectoUpdato.new()
      |> SelectoUpdato.update(%{
        "amount" => 2,
        "lines" => %{"mode" => "delta", "upsert" => [line]}
      })
      |> SelectoUpdato.filter({"id", 1})
      |> SelectoUpdato.execute(engine(domain, db))
    end

    before = stored(db)
    assert {:error, %{details: %{code: :required_data_rule_pending}}} = put.(" a")
    assert stored(db) == before
    assert {:ok, _} = put.("a")

    assert [[3, 5], [4, 1]] =
             sql(db, "SELECT id, amount FROM lines WHERE id IN (3, 4) ORDER BY id")
  end

  defp upsert(db, domain, attrs) do
    domain
    |> SelectoUpdato.new()
    |> SelectoUpdato.upsert(Map.put(attrs, "tenant_id", 7))
    |> SelectoUpdato.execute(engine(domain, db))
  end

  defp engine(domain, db),
    do: domain |> Selecto.configure!(db, adapter: Adapter) |> Selecto.with_tenant(7)

  defp stored(db), do: for(table <- ~w(orders lines), do: sql(db, "TABLE #{table} ORDER BY id"))

  defp sql(db, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(db, statement, [], [])
    rows
  end

  defp rule(scope, operations),
    do: rules(scope, "amount", operations, %{op: "number.gt", bound: "0"})

  defp rules(scope, path, operations, test) do
    %{
      schema: "selecto.data_rules.v1",
      normalizers: %{},
      definitions: %{positive: %{version: 1, test: test}},
      bindings: %{
        positive: %{
          subject: %{scope: scope, path: [path]},
          operations: operations,
          rule: %{id: :positive, version: 1}
        }
      }
    }
  end

  # A line names no tenant: only its order tells whose it is.
  defp orders(rules, line_rules \\ nil) do
    "orders"
    |> domain([tenant_id: :integer, amount: :integer], [[:tenant_id, :id]], rules)
    |> put_in([:source, :tenant_field], :tenant_id)
    |> put_in([:writes, :relationships], %{
      lines: %{
        writable: true,
        cardinality: :many,
        ownership: :owned,
        allowed_ops: [:insert, :update, :upsert],
        domain:
          domain(
            "lines",
            [order_id: :integer, amount: :integer, code: :string],
            [[:id]],
            line_rules
          ),
        child_key: :order_id,
        parent_key: :id,
        identity_fields: [:id],
        write: %{modes: [:delta], create: true, update: true}
      }
    })
  end

  defp domain(table, columns, targets, rules) do
    columns = [{:id, :integer} | columns]

    domain = %{
      name: table,
      source: %{
        source_table: table,
        primary_key: :id,
        fields: Keyword.keys(columns),
        columns: Map.new(columns, fn {name, type} -> {name, %{type: type}} end),
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: %{enabled: true},
          update: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: targets}
        },
        fields:
          Map.new(columns, fn {name, _type} ->
            {name, %{insertable: true, updatable: name not in [:id, :tenant_id, :code]}}
          end)
      }
    }

    if rules, do: Map.put(domain, :rules, rules), else: domain
  end
end
