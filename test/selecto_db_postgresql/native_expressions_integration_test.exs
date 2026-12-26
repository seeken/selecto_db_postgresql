defmodule SelectoDBPostgreSQL.NativeExpressionsIntegrationTest do
  @moduledoc """
  Date truncation, dispersion, ANY/ALL, JSON path existence, ordered arrays,
  computed values and set operations, each against hand-written SQL.
  """
  use ExUnit.Case, async: false

  alias Selecto.Expr
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup_all do
    schema = "selecto_native_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))

    for sql <- [
          "CREATE SCHEMA #{schema}",
          "CREATE TABLE #{schema}.sales (id int PRIMARY KEY, org_id int, kind text, total numeric, " <>
            "placed_at timestamp, paid_at timestamptz, due_on date, doc jsonb, secret text)",
          "CREATE TABLE #{schema}.lines (id int PRIMARY KEY, sale_id int, org_id int, qty int, doc jsonb)",
          """
          INSERT INTO #{schema}.sales VALUES
            (1, 1, 'web', 10, '2026-03-08 06:30:15', '2026-03-08 06:30:15+00', '2026-03-08', '{"a":{"b":null},"tags":["x","y"]}', 's'),
            (2, 1, 'web', 25, '2026-03-31 23:59:59', '2026-04-01 02:30:00+00', '2026-03-31', '{"a":{"b":5},"tags":[]}', 's'),
            (3, 1, 'shop', 40, '2026-11-01 00:00:00', '2026-11-01 05:30:00+00', '2026-11-01', '{"a":7}', 's'),
            (4, 2, 'shop', 75, '2026-12-31 12:00:00', '2026-12-31 23:30:00+00', '2026-12-31', '["a"]', 's'),
            (5, 1, 'shop', NULL, NULL, NULL, NULL, NULL, 's')
          """,
          """
          INSERT INTO #{schema}.lines VALUES
            (1, 1, 1, 9, '{}'), (2, 1, 1, 3, '{}'), (3, 1, 1, 5, '{}'), (4, 2, 1, NULL, '{}'),
            (5, 2, 1, 2, '{}'), (6, 4, 2, 80, '{}')
          """
        ],
        do: {:ok, _} = Adapter.execute(admin, sql, [], [])

    # The caller's zone is not UTC, so a truncation that loses the type shows.
    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 1)
      |> Keyword.put(:parameters, search_path: schema, timezone: "America/New_York")
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP SCHEMA #{schema} CASCADE", [], [])
    end)

    %{connection: connection}
  end

  defp sales(%{connection: connection}),
    do: Selecto.configure!(sales_domain(), connection, adapter: Adapter)

  defp lines(%{connection: connection}),
    do: Selecto.configure!(lines_domain(), connection, adapter: Adapter)

  defp rows(query) do
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    rows
  end

  defp sql_rows(%{connection: connection}, sql) do
    assert {:ok, %{rows: rows}} = Adapter.execute(connection, sql, [], [])
    rows
  end

  test "date_trunc gives a timestamp of the field's type, at every unit", context do
    for unit <- ~w(second minute hour day week month quarter year)a,
        field <- ~w(placed_at paid_at) do
      query =
        context
        |> sales()
        |> Selecto.select(["id", Expr.as(Expr.date_trunc(unit, field), "start")])
        |> Selecto.order_by(["id"])

      expected =
        sql_rows(context, "SELECT id, date_trunc('#{unit}', #{field}) FROM sales ORDER BY id")

      assert rows(query) == expected
    end

    [[placed, paid, due]] =
      context
      |> sales()
      |> Selecto.select(for f <- ~w(placed_at paid_at due_on), do: Expr.date_trunc(:month, f))
      |> Selecto.filter({"id", 2})
      |> rows()

    assert NaiveDateTime.compare(placed, ~N[2026-03-01 00:00:00]) == :eq
    # 02:30 UTC on 1 April is still 31 March in the session's zone.
    assert DateTime.compare(paid, ~U[2026-03-01 05:00:00Z]) == :eq
    assert NaiveDateTime.compare(due, ~N[2026-03-01 00:00:00]) == :eq
  end

  test "a named zone truncates the instant there and keeps its type", context do
    query =
      context
      |> sales()
      |> Selecto.select(["id", Expr.date_trunc("day", "paid_at", timezone: "Asia/Tokyo")])
      |> Selecto.order_by(["id"])

    assert rows(query) ==
             sql_rows(
               context,
               "SELECT id, date_trunc('day', paid_at, 'Asia/Tokyo') FROM sales ORDER BY id"
             )

    assert [[1, %DateTime{}] | _] = rows(query)
  end

  test "date_trunc groups, orders and filters", context do
    month = Expr.date_trunc(:month, "placed_at")

    query =
      context
      |> sales()
      |> Selecto.select([Expr.as(month, "month"), Expr.sum("total")])
      |> Selecto.filter(Expr.gte(month, ~N[2026-03-01 00:00:00]))
      |> Selecto.filter(Expr.lt(month, ~N[2026-12-01 00:00:00]))
      |> Selecto.group_by([month])
      |> Selecto.order_by([Expr.desc(month)])

    assert rows(query) ==
             sql_rows(context, """
             SELECT date_trunc('month', placed_at), sum(total) FROM sales
             WHERE date_trunc('month', placed_at) >= '2026-03-01'
               AND date_trunc('month', placed_at) < '2026-12-01'
             GROUP BY 1 ORDER BY 1 DESC
             """)

    between =
      context
      |> sales()
      |> Selecto.select(["id"])
      |> Selecto.filter(Expr.between(month, ~N[2026-03-01 00:00:00], ~N[2026-11-01 00:00:00]))
      |> Selecto.order_by(["id"])

    assert rows(between) == [[1], [2]]
  end

  test "stddev and variance are the sample estimators", context do
    query =
      context
      |> sales()
      |> Selecto.select(
        for f <- ~w(stddev variance stddev_samp stddev_pop var_samp var_pop)a,
            do: apply(Expr, f, ["total"])
      )

    assert rows(query) ==
             sql_rows(context, """
             SELECT stddev_samp(total), var_samp(total), stddev_samp(total), stddev_pop(total),
                    var_samp(total), var_pop(total) FROM sales
             """)

    one =
      context |> sales() |> Selecto.select([Expr.stddev("total")]) |> Selecto.filter({"id", 1})

    assert rows(one) == [[nil]]
  end

  test "ANY and ALL compare with a governed one-column query", context do
    unbound =
      context |> lines() |> Selecto.select(["qty"]) |> Selecto.filter({"qty", :not_null})

    quantities = Selecto.with_tenant(unbound, 1)

    for {compare, quantifier} <- [compare_any: "ANY", compare_all: "ALL"],
        {op, sql} <- [eq: "=", ne: "<>", gt: ">", gte: ">=", lt: "<", lte: "<="] do
      query =
        context
        |> sales()
        |> Selecto.with_tenant(1)
        |> Selecto.select(["id"])
        |> Selecto.filter(apply(Expr, compare, [op, "total", quantities]))
        |> Selecto.order_by(["id"])

      assert rows(query) ==
               sql_rows(context, """
               SELECT id FROM sales WHERE org_id = 1 AND total #{sql} #{quantifier}
                 (SELECT qty FROM lines WHERE org_id = 1 AND qty IS NOT NULL) ORDER BY id
               """)

      # Without a tenant it would compare a sale with the lines of another one.
      assert {:error, %Selecto.Error{details: %{code: :missing_tenant_scope}}} =
               context
               |> sales()
               |> Selecto.select(["id"])
               |> Selecto.filter(apply(Expr, compare, [op, "total", unbound]))
               |> Selecto.execute()
    end

    # The query's own tenant applies inside, with the parent's parameters around it.
    query =
      context
      |> sales()
      |> Selecto.with_tenant(2)
      |> Selecto.select(["id"])
      |> Selecto.filter({"kind", "shop"})
      |> Selecto.filter(
        Expr.compare_all(
          :gt,
          Expr.multiply("total", 2),
          context
          |> lines()
          |> Selecto.with_tenant(2)
          |> Selecto.select(["qty"])
          |> Selecto.filter({"qty", {:gt, 2}})
        )
      )

    assert rows(query) == [[4]]

    # No row: ALL holds, ANY does not.
    none =
      context
      |> lines()
      |> Selecto.with_tenant(1)
      |> Selecto.select(["qty"])
      |> Selecto.filter({"id", 0})

    base = context |> sales() |> Selecto.with_tenant(1) |> Selecto.select([{:count, "*"}])
    assert rows(Selecto.filter(base, Expr.compare_all(:gt, "total", none))) == [[4]]
    assert rows(Selecto.filter(base, Expr.compare_any(:gt, "total", none))) == [[0]]
  end

  test "a JSON path exists whatever it holds, through keys and indexes", context do
    base = context |> sales() |> Selecto.select(["id"]) |> Selecto.order_by(["id"])

    for {path, ids} <- [{"$.a.b", [[1], [2]]}, {"$.a", [[1], [2], [3]]}, {"$.tags[1]", [[1]]}] do
      filter = Expr.json_path_exists("doc", path)
      assert rows(Selecto.filter(base, filter)) == ids
      assert rows(Selecto.json_filter(base, filter)) == ids
    end

    assert rows(Selecto.filter(base, Expr.not(Expr.json_path_exists("doc", "$.a")))) == [[4], [5]]
    assert rows(Selecto.filter(base, Expr.field_exists("doc.a"))) == [[1], [2], [3]]

    # json_exists also finds a string element of an array.
    assert rows(Selecto.json_filter(base, {:json_exists, "doc", "a"})) == [[1], [2], [3], [4]]
    assert rows(Selecto.json_filter(base, {:json_exists, "doc", "$.tags.x"})) == [[1]]

    # A path names one place, and one that does not is refused, not false.
    for path <- ["$[*]", "$.tags[*]", "$.a.*", "$[-1]", "$.tags[-1]"],
        filter = Expr.json_path_exists("doc", path),
        filter <- [filter, Expr.not(filter)] do
      assert_raise ArgumentError, ~r/invalid JSON path segment: "(\*|-1)"/, fn ->
        base |> Selecto.filter(filter) |> Selecto.to_sql()
      end
    end

    assert_raise ArgumentError, ~r/invalid JSON path segment/, fn ->
      base
      |> Selecto.json_select({:json_extract, "doc", "$.tags[*]", as: "t"})
      |> Selecto.to_sql()
    end

    last = Selecto.json_select(base, {:json_extract_text, "doc", "$.tags[-1]", as: "t"})
    assert [[1, "y"] | _rest] = rows(last)
  end

  test "a number in a JSON path is an index or a key, whichever the value has", context do
    documents = [
      ~s({"a":5}),
      ~s({"a":"x"}),
      ~s({"a":true}),
      ~s({"a":null}),
      ~s({}),
      ~s({"a":{"b":1}}),
      ~s({"a":{"0":7,"1":[4]}}),
      ~s({"a":[9,[3,{"0":"x"}]]}),
      ~s({"a":[null]}),
      ~s([6,[7]])
    ]

    {:ok, _} =
      Adapter.execute(context.connection, "CREATE TABLE documents (id int, doc jsonb)", [], [])

    for {document, id} <- Enum.with_index(documents, 1),
        do:
          {:ok, _} =
            Adapter.execute(
              context.connection,
              "INSERT INTO documents VALUES (#{id}, '#{document}')",
              [],
              []
            )

    base =
      sales_domain()
      |> put_in([:source, :source_table], "documents")
      |> put_in([:source, :fields], [:id, :doc])
      |> put_in([:source, :associations], %{})
      |> Map.put(:joins, %{})
      |> Selecto.configure!(context.connection, adapter: Adapter)

    for {path, texts, ids} <- [
          {["a", 0], %{7 => "7", 8 => "9"}, [7, 8, 9]},
          {["a", 1, 0], %{7 => "4", 8 => "3"}, [7, 8]},
          {["a", 1, 1, 0], %{8 => "x"}, [8]},
          {["a", 2], %{}, []},
          {["a", "01", 0], %{8 => "3"}, [8]},
          {[0], %{10 => "6"}, [10]},
          {[1, 0], %{10 => "7"}, [10]}
        ],
        dotted <- dotted(path) do
      query =
        base
        |> Selecto.select([
          "id",
          {:computed_value, ["json_text", "doc", path]}
        ])
        |> Selecto.json_select({:json_extract_text, "doc", dotted, as: "text"})
        |> Selecto.order_by(["id"])

      assert for([id, text, _] <- rows(query), text, into: %{}, do: {id, text}) == texts
      assert for([id, _, text] <- rows(query), text, into: %{}, do: {id, text}) == texts

      exists = Selecto.filter(query, Expr.json_path_exists("doc", dotted))
      assert Enum.map(rows(exists), &hd/1) == ids
    end
  end

  test "json_filter names the root's column beside a join with the same column", context do
    query =
      context
      |> sales()
      |> Selecto.select(["id", "lines.qty"])
      |> Selecto.json_filter(Expr.json_path_exists("doc", "$.a.b"))
      |> Selecto.order_by(["id", {"lines.qty", :asc}])

    assert rows(query) == [[1, 3], [1, 5], [1, 9], [2, 2], [2, nil]]
  end

  test "an array collection keeps its order and limit", context do
    collection = fn options ->
      context
      |> sales()
      |> Selecto.select(["id"])
      |> Selecto.subselect([
        Map.merge(
          %{fields: ["qty"], target_schema: :line, format: :array_agg, alias: "qtys"},
          options
        )
      ])
      |> Selecto.order_by(["id"])
      |> rows()
    end

    assert collection.(%{order_by: [{:desc, :qty}]}) ==
             sql_rows(context, """
             SELECT id, (SELECT array_agg(qty ORDER BY qty DESC) FROM lines WHERE sale_id = sales.id)
             FROM sales ORDER BY id
             """)

    assert collection.(%{order_by: [{:asc, :qty}], limit: 2}) == [
             [1, [3, 5]],
             [2, [2, nil]],
             [3, nil],
             [4, [80]],
             [5, nil]
           ]

    for format <- [:array_agg, :json_agg] do
      nulls_last = %{order_by: [{:desc_nulls_last, :qty}], format: format}
      assert [[1, [9, 5, 3]], [2, [2, nil]] | _] = collection.(nulls_last)

      nulls_first = %{order_by: [{:asc_nulls_first, :qty}], format: format}
      assert [[1, [3, 5, 9]], [2, [nil, 2]] | _] = collection.(nulls_first)
    end
  end

  test "computed values cast, calculate and null out", context do
    query =
      context
      |> sales()
      |> Selecto.select([
        Expr.cast("total", :integer),
        Expr.divide(Expr.subtract("total", 10), Expr.nullif("id", {:literal, 1})),
        {:computed_value, ["nullif", ["field", "kind"], ["literal", "web"]]}
      ])
      |> Selecto.filter(Expr.gte(Expr.multiply("total", "id"), 10))
      |> Selecto.order_by(["id"])

    assert rows(query) ==
             sql_rows(context, """
             SELECT total::bigint, (total - 10) / nullif(id, 1)::numeric, nullif(kind, 'web')
             FROM sales WHERE total * id >= 10 ORDER BY id
             """)
  end

  test "a literal keeps its type in computed values", context do
    text = {:literal, "00701"}

    expressions = [
      Expr.cast(text, :string),
      Expr.cast(Expr.coalesce([Expr.nullif(text, text), text]), :string),
      Expr.cast(Expr.nullif(text, {:literal, "701"}), :string),
      Expr.cast(text, :integer),
      Expr.cast(Expr.nullif({:literal, Decimal.new("1.50")}, {:literal, 2.5}), :decimal),
      Expr.cast({:literal, "2026-03-08"}, :date)
    ]

    query = context |> sales() |> Selecto.select(expressions) |> Selecto.filter({"id", 1})

    assert [["00701", "00701", "00701", 701, decimal, date]] = rows(query)
    assert Decimal.equal?(decimal, "1.5")
    assert to_string(date) == "2026-03-08"
  end

  test "set operations combine columns by position", context do
    left = context |> sales() |> Selecto.select(["id", "org_id"])
    right = context |> sales() |> Selecto.select(["org_id", "id"])

    assert_raise Selecto.SetOperations.Validation.SchemaError, ~r/different order/, fn ->
      Selecto.union(left, right)
    end

    query =
      left
      |> Selecto.union(right, column_mapping: [{"id", "org_id"}, {"org_id", "id"}])

    assert Enum.sort(rows(query)) ==
             Enum.sort(
               sql_rows(
                 context,
                 "SELECT id, org_id FROM sales UNION SELECT org_id, id FROM sales"
               )
             )
  end

  test "a decimal can be selected as a literal", context do
    for literal <- [Decimal.new("1.50"), Expr.lit(Decimal.new("1.50"))] do
      query = context |> sales() |> Selecto.select([literal]) |> Selecto.filter({"id", 1})
      assert [[value]] = rows(query)
      assert Decimal.equal?(value, "1.5")
    end
  end

  defp dotted(path) do
    ["$." <> Enum.join(path, "."), "$" <> Enum.map_join(path, &step/1)]
  end

  defp step(key) when is_binary(key), do: "." <> key
  defp step(index), do: "[#{index}]"

  defp sales_domain do
    %{
      name: "Sales",
      source: %{
        source_table: "sales",
        primary_key: :id,
        tenant_field: :org_id,
        fields: [:id, :org_id, :kind, :total, :placed_at, :paid_at, :due_on, :doc, :secret],
        redact_fields: [:secret],
        columns: %{
          id: %{type: :integer},
          org_id: %{type: :integer},
          kind: %{type: :string},
          total: %{type: :decimal},
          placed_at: %{type: :naive_datetime},
          paid_at: %{type: :utc_datetime},
          due_on: %{type: :date},
          doc: %{type: :json},
          secret: %{type: :string}
        },
        associations: %{
          lines: %{field: :lines, queryable: :line, owner_key: :id, related_key: :sale_id}
        }
      },
      schemas: %{line: lines_source()},
      joins: %{lines: %{name: "Lines", type: :left}}
    }
  end

  defp lines_domain, do: %{name: "Lines", source: lines_source(), schemas: %{}, joins: %{}}

  defp lines_source do
    %{
      source_table: "lines",
      primary_key: :id,
      tenant_field: :org_id,
      fields: [:id, :sale_id, :org_id, :qty, :doc],
      redact_fields: [],
      columns: %{
        id: %{type: :integer},
        sale_id: %{type: :integer},
        org_id: %{type: :integer},
        qty: %{type: :integer},
        doc: %{type: :json}
      },
      associations: %{}
    }
  end
end
