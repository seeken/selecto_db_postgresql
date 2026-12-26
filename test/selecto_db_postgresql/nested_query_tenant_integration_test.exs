Code.require_file("test/support/refused_domains.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.NestedQueryTenantIntegrationTest do
  @moduledoc """
  A query limited to a tenant refuses a nested query that is not, for every way
  to nest one, and reads only that tenant's rows when both are bound.
  """
  use ExUnit.Case, async: false

  alias Selecto.Expr
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoTest.RefusedDomains
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup_all do
    schema = "selecto_nested_tenant_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))

    for sql <- [
          "CREATE SCHEMA #{schema}",
          "CREATE TABLE #{schema}.accounts (id int PRIMARY KEY, tenant_id int, parent_id int, total int)",
          "CREATE TABLE #{schema}.invoices (id int PRIMARY KEY, org_id int, account_id int, amount int)",
          "CREATE TABLE #{schema}.regions (id int PRIMARY KEY, account_id int)",
          "CREATE TABLE #{schema}.towns (id int PRIMARY KEY, account_id int)",
          "CREATE TABLE #{schema}.labels (id int PRIMARY KEY)",
          "CREATE TABLE #{schema}.account_labels (account_id int, label_id int, org_id int)",
          # A shipment belongs to owner_id; its tenant_id is another company, the carrier.
          "CREATE TABLE #{schema}.shipments (id int PRIMARY KEY, owner_id int, tenant_id int, account_id int)",
          "INSERT INTO #{schema}.shipments VALUES (1, 1, 30, 1), (2, 1, 1, 1), (3, 1, 2, 2), (4, 2, 1, 3)",
          # Accounts 1 to 3 are tenant 1's. Tenant 2 has invoices for account 2
          # and one larger than any total, so reading them changes every answer.
          "INSERT INTO #{schema}.accounts VALUES (1, 1, NULL, 10), (2, 1, 1, 20), (3, 1, 2, 30), (4, 2, 1, 40)",
          "INSERT INTO #{schema}.invoices VALUES (1, 1, 1, 5), (2, 2, 2, 15), (3, 2, 3, 99)",
          "INSERT INTO #{schema}.regions VALUES (1, 1), (2, 2)",
          "INSERT INTO #{schema}.towns VALUES (1, 3)",
          "INSERT INTO #{schema}.labels VALUES (7), (8)",
          "INSERT INTO #{schema}.account_labels VALUES (1, 7, 1), (1, 8, 2), (2, 8, 2)"
        ],
        do: {:ok, _} = Adapter.execute(admin, sql, [], [])

    # A builder may read while its statement holds a connection.
    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP SCHEMA #{schema} CASCADE", [], [])
    end)

    %{connection: connection}
  end

  # Each takes the outer query and the invoices query, whose tenant column is
  # org_id; the ids are what tenant 1 may see.
  defp nestings do
    [
      in: {&Selecto.filter(&1, Expr.subquery_in("id", column(&2, "account_id"))), [1]},
      not_in:
        {&Selecto.filter(&1, Expr.not(Expr.subquery_in("id", column(&2, "account_id")))), [2, 3]},
      any: {&Selecto.filter(&1, Expr.compare_any(:eq, "id", column(&2, "account_id"))), [1]},
      greater_than_all:
        {&Selecto.filter(&1, Expr.compare_all(:gt, "total", column(&2, "amount"))), [1, 2, 3]},
      exists:
        {&Selecto.filter(
           &1,
           {:exists, &2 |> column("id") |> Selecto.filter({"amount", {:gt, 50}})}
         ), []},
      cte: {&cte/2, [1]},
      ctes: {&ctes/2, [1]},
      join_subquery: {&join_subquery/2, [1]},
      lateral_join: {&lateral_join/2, [1, 2, 3]}
    ]
  end

  defp column(query, name), do: Selecto.select(query, [name])

  defp cte(outer, invoices) do
    Selecto.with_cte(outer, "billed", fn -> column(invoices, "account_id") end,
      columns: ["account_id"],
      join: [type: :inner, owner_key: :id, related_key: :account_id, fields: :infer]
    )
  end

  defp ctes(outer, invoices) do
    body =
      Selecto.Advanced.CTE.create_cte("billed", fn -> column(invoices, "account_id") end,
        columns: ["account_id"]
      )

    Selecto.with_ctes(outer, [body],
      joins: [{"billed", [type: :inner, owner_key: :id, related_key: :account_id]}]
    )
  end

  defp join_subquery(outer, invoices) do
    outer
    |> Selecto.join_subquery(:billed, column(invoices, "account_id"),
      type: :inner,
      on: [%{left: "id", right: "account_id"}]
    )
    |> Selecto.select(["billed.account_id"])
  end

  defp lateral_join(outer, invoices) do
    Selecto.lateral_join(
      outer,
      :cross,
      fn _outer ->
        invoices |> column("amount") |> Selecto.order_by([{"amount", :desc}]) |> Selecto.limit(1)
      end,
      "largest"
    )
  end

  defp accounts(%{connection: connection}),
    do: accounts_domain() |> Selecto.configure!(connection, adapter: Adapter) |> column("id")

  defp invoices(%{connection: connection}),
    do: Selecto.configure!(invoices_domain(), connection, adapter: Adapter)

  defp regions(%{connection: connection}),
    do: Selecto.configure!(regions_domain(), connection, adapter: Adapter)

  defp ids(query) do
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    rows |> Enum.map(&hd/1) |> Enum.sort()
  end

  # A query without a tenant is checked when it is compiled.
  defp assert_unpaired(query) do
    assert {:error, %Selecto.Error{details: %{code: :missing_tenant_scope}}} =
             Selecto.execute(query)
  end

  defp assert_refused(fun, code \\ :missing_tenant_scope) do
    error = assert_raise Selecto.Builder.ScopeRefusal, fun
    assert error.error.details.code == code
    error
  end

  test "an unbound nested query is refused when added, naming its domain", context do
    outer = context |> accounts() |> Selecto.with_tenant(1)

    for {kind, {nest, _ids}} <- nestings() do
      error = assert_refused(fn -> nest.(outer, invoices(context)) end)
      assert error.message =~ ~s("Invoices"), "#{kind}"
      assert error.message =~ "with_tenant", "#{kind}"
    end
  end

  test "a tenant attached to the outer query afterwards does not bypass the rule", context do
    for {kind, {nest, _ids}} <- nestings() do
      query = context |> accounts() |> nest.(invoices(context)) |> Selecto.with_tenant(1)

      assert_refused(fn -> Selecto.to_sql(query) end)

      assert {:error, %Selecto.Error{details: %{code: :missing_tenant_scope}}} =
               Selecto.execute(query),
             "#{kind}"
    end
  end

  test "the same tenant under another column name reads only that tenant", context do
    bound = context |> invoices() |> Selecto.with_tenant(1)

    for {kind, {nest, expected}} <- nestings() do
      before = context |> accounts() |> Selecto.with_tenant(1) |> nest.(bound)
      later = context |> accounts() |> nest.(bound) |> Selecto.with_tenant(1)
      assert ids(before) == expected, "#{kind}"
      assert ids(later) == expected, "#{kind}, tenant attached last"
    end

    # The rows an unbound nested query would give: tenant 2's decide.
    for {kind, condition} <- [
          not_in: "id NOT IN (SELECT account_id FROM invoices)",
          greater_than_all: "total > ALL (SELECT amount FROM invoices)"
        ] do
      assert sql_ids(context, "SELECT id FROM accounts WHERE id <= 3 AND #{condition}") == []

      {nest, _ids} = nestings()[kind]
      context |> accounts() |> nest.(invoices(context)) |> assert_unpaired()
    end
  end

  test "another tenant is refused, whenever it is attached", context do
    other = context |> invoices() |> Selecto.with_tenant(2)

    for {_kind, {nest, _ids}} <- nestings() do
      assert_refused(
        fn -> context |> accounts() |> Selecto.with_tenant(1) |> nest.(other) end,
        :tenant_scope_mismatch
      )

      later = context |> accounts() |> nest.(other) |> Selecto.with_tenant(1)
      assert_refused(fn -> Selecto.to_sql(later) end, :tenant_scope_mismatch)
    end
  end

  test "both halves of a recursive CTE need the tenant", context do
    tree = fn outer, base, step ->
      Selecto.with_recursive_cte(outer, "tree",
        columns: ["id"],
        base_query: fn -> Selecto.filter(base, {"parent_id", nil}) end,
        recursive_query: fn _tree ->
          step
          |> Selecto.join(:tree,
            source: "tree",
            type: :inner,
            owner_key: :parent_id,
            related_key: :id,
            fields: %{id: %{type: :integer}}
          )
        end,
        join: [type: :inner, owner_key: :id, related_key: :id]
      )
    end

    unbound = accounts(context)
    bound = Selecto.with_tenant(unbound, 1)

    assert ids(tree.(bound, bound, bound)) == [1, 2, 3]

    for {base, step} <- [{unbound, bound}, {bound, unbound}] do
      assert_refused(fn -> tree.(bound, base, step) end)
      later = unbound |> tree.(base, step) |> Selecto.with_tenant(1)
      assert_refused(fn -> Selecto.to_sql(later) end)
    end
  end

  test "set operands agree on the tenant through their own fields", context do
    accounts = accounts(context)
    invoices = context |> invoices() |> column("account_id")
    regions = context |> regions() |> column("account_id")

    union = Selecto.union(Selecto.with_tenant(accounts, 1), Selecto.with_tenant(invoices, 1))
    assert ids(union) == [1, 2, 3]

    shared = Selecto.except(Selecto.with_tenant(accounts, 1), regions)
    assert ids(shared) == [3]
    assert ids(Selecto.union(regions, Selecto.with_tenant(invoices, 1))) == [1, 2]

    for {left, right} <- [{1, nil}, {nil, 1}, {1, 2}] do
      bind = fn query, tenant ->
        if tenant, do: Selecto.with_tenant(query, tenant), else: query
      end

      for operation <- [:union, :intersect, :except] do
        error =
          assert_raise Selecto.PolicyViolation, fn ->
            apply(Selecto, operation, [bind.(accounts, left), bind.(invoices, right)])
          end

        assert error.type == :mixed_tenant_scopes
      end
    end

    # A combined query nested in a bound one: every operand is checked.
    both = Selecto.union(accounts, invoices)
    nest = &Selecto.filter(&1, Expr.subquery_in("id", both))
    assert_refused(fn -> accounts |> Selecto.with_tenant(1) |> nest.() end)
    assert_refused(fn -> accounts |> nest.() |> Selecto.with_tenant(1) |> Selecto.to_sql() end)
  end

  test "the rule reaches a query two levels deep, also through a shared table", context do
    inner = context |> invoices() |> column("account_id")

    in_regions = fn invoices ->
      context |> regions() |> Selecto.filter(Expr.subquery_in("account_id", invoices))
    end

    outer = context |> accounts() |> Selecto.with_tenant(1)

    for nest <- [
          &Selecto.filter(&1, Expr.subquery_in("id", column(&2, "account_id"))),
          fn outer, query -> cte(outer, query) end,
          fn outer, query -> join_subquery(outer, query) end
        ] do
      assert_refused(fn -> outer |> nest.(in_regions.(inner)) |> Selecto.to_sql() end)
      assert ids(nest.(outer, in_regions.(Selecto.with_tenant(inner, 1)))) == [1]
    end

    middle =
      context
      |> invoices()
      |> column("account_id")
      |> Selecto.filter(Expr.subquery_in("account_id", accounts(context)))

    later =
      context
      |> accounts()
      |> Selecto.filter(Expr.subquery_in("id", Selecto.with_tenant(middle, 1)))

    assert_refused(fn -> Selecto.to_sql(later) end)
  end

  test "required filters and recorded host scope count as the tenant", context do
    nest = &Selecto.filter(&1, Expr.subquery_in("id", column(&2, "account_id")))

    required = context |> accounts() |> Selecto.Tenant.require_tenant_filter("tenant_id", 1)

    recorded =
      context
      |> accounts()
      |> Selecto.filter({"tenant_id", 1})
      |> Selecto.Tenant.mark_host_scope()

    for outer <- [required, recorded] do
      assert_refused(fn -> nest.(outer, invoices(context)) end)
      assert ids(nest.(outer, context |> invoices() |> Selecto.with_tenant(1))) == [1]

      org = context |> invoices() |> Selecto.Tenant.require_tenant_filter("org_id", 1)
      assert ids(nest.(outer, org)) == [1]
    end

    # A scope that names no tenant outright cannot be compared.
    several =
      context |> accounts() |> Selecto.Tenant.require_tenant_filter({:not, {"tenant_id", 2}})

    assert_refused(fn -> nest.(several, context |> invoices() |> Selecto.with_tenant(1)) end)
  end

  test "a schema prefix routes the nested query too; a conflicting one is refused", context do
    nest = &Selecto.filter(&1, Expr.subquery_in("id", column(&2, "account_id")))
    outer = context |> accounts() |> Selecto.with_tenant(%{prefix: "tenant_a"})

    {sql, []} = outer |> nest.(invoices(context)) |> Selecto.to_sql()
    assert sql =~ ~r/tenant_a"?\."?accounts/
    assert sql =~ ~r/tenant_a"?\."?invoices/

    other = context |> invoices() |> Selecto.with_tenant(%{prefix: "tenant_b"})
    assert_raise Selecto.Builder.ScopeRefusal, fn -> outer |> nest.(other) |> Selecto.to_sql() end
  end

  test "an outer query without a tenant is refused, a shared nested table is not", context do
    nest = &Selecto.filter(&1, Expr.subquery_in("id", column(&2, "account_id")))

    assert_unpaired(nest.(accounts(context), invoices(context)))

    assert_unpaired(nest.(accounts(context), context |> invoices() |> Selecto.with_tenant(2)))

    assert ids(nest.(accounts(context), regions(context))) == [1, 2]
    assert ids(nest.(context |> accounts() |> Selecto.with_tenant(1), regions(context))) == [1, 2]
  end

  # The ids hand-written SQL gives over the same tables.
  defp sql_ids(%{connection: connection}, sql) do
    {:ok, %{rows: rows}} = Adapter.execute(connection, sql, [], [])
    rows |> Enum.map(&hd/1) |> Enum.sort()
  end

  @org_id %{tenant_id: 1, tenant_field: "org_id"}

  # Regions is a shared table; its invoices belong to tenants. The domain does not load,
  # and its builders keep to the tenant all the same.
  defp billed_regions(%{connection: connection}, table \\ "regions") do
    regions_domain()
    |> put_in([:source, :source_table], table)
    |> put_in([:source, :associations], %{
      invoices: %{
        queryable: :invoices,
        field: :invoices,
        owner_key: :account_id,
        related_key: :account_id
      }
    })
    |> Map.put(:schemas, %{invoices: invoices_domain().source})
    |> Map.put(:joins, %{invoices: %{type: :inner, name: "invoices"}})
    |> RefusedDomains.refused!(connection, adapter: Adapter)
  end

  test "a shared table joined to a tenant relation is refused unless it is bound", context do
    joined = context |> billed_regions() |> Selecto.filter({"invoices.amount", {:gt, 0}})
    related = context |> billed_regions() |> Selecto.filter(Expr.related_exists("invoices"))
    nest = &Selecto.filter(&1, Expr.subquery_in("id", column(&2, "account_id")))

    # Account 2 is reached only through tenant 2's invoice.
    assert sql_ids(context, """
           SELECT id FROM accounts WHERE id IN (
             SELECT r.account_id FROM regions r JOIN invoices i ON i.account_id = r.account_id)
           """) == [1, 2]

    for nested <- [joined, related],
        nest <- [nest, &cte/2, &join_subquery/2, &union_operand/2] do
      outer = context |> accounts() |> Selecto.with_tenant(1)
      assert_refused(fn -> nest.(outer, nested) end)
    end

    later = context |> accounts() |> nest.(joined) |> Selecto.with_tenant(1)
    assert {:error, %Selecto.Error{code: :missing_tenant_scope}} = Selecto.execute(later)

    bound = Selecto.with_tenant(related, @org_id)

    expected =
      sql_ids(context, """
      SELECT id FROM accounts WHERE tenant_id = 1 AND id IN (
        SELECT r.account_id FROM regions r WHERE EXISTS (
          SELECT 1 FROM invoices i WHERE i.account_id = r.account_id AND i.org_id = 1))
      """)

    assert expected == [1]

    for nest <- [nest, &cte/2, &join_subquery/2] do
      assert ids(nest.(context |> accounts() |> Selecto.with_tenant(1), bound)) == expected
    end
  end

  test "a tenant that is a primary key is no limit on another table's key", context do
    organisations = fn ->
      accounts_domain()
      |> put_in([:source, :tenant_field], :id)
      |> put_in([:source, :associations], %{
        invoices: %{queryable: :invoices, field: :invoices, owner_key: :id, related_key: :org_id}
      })
      |> Map.put(:schemas, %{invoices: invoices_domain().source})
      |> Map.put(:joins, %{invoices: %{type: :inner, name: "invoices"}})
      |> Selecto.configure!(context.connection, adapter: Adapter)
      |> Selecto.with_tenant(2)
    end

    organisation = column(organisations.(), "id")

    # Organisation 2 has invoices 2 and 3; its town is reached through invoice 3.
    assert ids(column(organisations.(), "invoices.id")) == [2, 3]
    billed = Selecto.filter(organisation, Expr.related_exists("invoices", {"id", 3}))
    assert ids(billed) == [2]

    invoices = context |> invoices() |> Selecto.with_tenant(2) |> Selecto.filter({"id", 3})
    nest = &Selecto.filter(&1, {:exists, column(&2, "id")})
    assert ids(nest.(organisation, invoices)) == [2]
    assert ids(Selecto.union(organisation, column(invoices, "id"))) == [2, 3]

    towns = context |> billed_regions("towns") |> Selecto.filter(Expr.related_exists("invoices"))
    assert_refused(fn -> nest.(organisation, towns) end)
    bound = Selecto.with_tenant(towns, %{@org_id | tenant_id: 2})
    assert ids(nest.(organisation, bound)) == [2]
  end

  defp union_operand(outer, nested), do: Selecto.union(outer, column(nested, "account_id"))

  test "a tenant attached to a shared root limits what it nests", context do
    outer =
      context
      |> billed_regions()
      |> column("account_id")
      |> Selecto.with_tenant(@org_id)
      |> Selecto.filter(Expr.related_exists("invoices"))

    nest =
      &Selecto.filter(outer, Expr.not(Expr.subquery_in("account_id", column(&1, "account_id"))))

    assert_refused(fn -> nest.(invoices(context)) end)

    assert_refused(
      fn -> nest.(context |> invoices() |> Selecto.with_tenant(2)) end,
      :tenant_scope_mismatch
    )

    nested = context |> invoices() |> Selecto.with_tenant(1) |> Selecto.filter({"amount", 99})

    assert ids(nest.(nested)) ==
             sql_ids(context, """
             SELECT r.account_id FROM regions r
             WHERE EXISTS (SELECT 1 FROM invoices i WHERE i.account_id = r.account_id AND i.org_id = 1)
               AND r.account_id NOT IN (SELECT account_id FROM invoices WHERE org_id = 1 AND amount = 99)
             """)
  end

  # Accounts with every way to reach a tenant's rows from it; its regions belong to it.
  # `tenant_field` is nil for a root that does not declare its tenant column: that domain
  # does not load.
  defp ledgers(%{connection: connection}, tenant_field) do
    configure = if tenant_field, do: &Selecto.configure!/3, else: &RefusedDomains.refused!/3

    link = fn queryable, owner_key, related_key ->
      %{queryable: queryable, field: queryable, owner_key: owner_key, related_key: related_key}
    end

    invoices = Map.put(link.(:invoices, :id, :account_id), :cardinality, :many)

    labels =
      link.(:labels, :id, :id)
      |> Map.put(:through, %{
        table: "account_labels",
        owner_key: :account_id,
        related_key: :label_id
      })

    relation = &domain("", &1, &2, &3).source
    left = &%{type: :left, name: &1}

    domain("Ledgers", "accounts", tenant_field, [:id, :tenant_id, :total])
    |> update_in([:source, :fields], &(&1 ++ [:billed]))
    |> put_in([:source, :columns, :billed], %{
      type: :integer,
      computed: %{
        kind: :association_aggregate,
        association: :invoices,
        function: :sum,
        field: :amount
      }
    })
    |> put_in([:source, :associations], %{
      invoices: invoices,
      regions:
        Map.merge(link.(:regions, :id, :account_id), %{cardinality: :many, ownership: :owned}),
      labels: labels
    })
    |> Map.put(:schemas, %{
      invoices: invoices_domain().source,
      regions:
        relation.("regions", nil, [:id, :account_id])
        |> Map.put(:associations, %{
          bills: %{link.(:invoices, :account_id, :account_id) | field: :bills}
        }),
      labels: relation.("labels", nil, [:id]),
      account_labels: relation.("account_labels", :org_id, [:account_id, :label_id, :org_id])
    })
    |> Map.put(:joins, %{
      invoices: left.("invoices"),
      regions: Map.put(left.("regions"), :joins, %{bills: left.("bills")}),
      labels: left.("labels")
    })
    |> configure.(connection, adapter: Adapter)
    |> column("id")
  end

  defp rows(query) do
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    Enum.sort(rows)
  end

  defp sql_rows(%{connection: connection}, sql) do
    {:ok, %{rows: rows}} = Adapter.execute(connection, sql, [], [])
    Enum.sort(rows)
  end

  # Each reach, and the same read written by hand for tenant 1.
  defp reaches do
    amounts = "SELECT i.amount FROM invoices i WHERE i.account_id = a.id AND i.org_id = 1"

    [
      join:
        {&Selecto.select(&1, ["invoices.amount"]),
         "SELECT a.id, i.amount FROM accounts a LEFT JOIN invoices i ON i.account_id = a.id AND i.org_id = 1 WHERE a.tenant_id = 1"},
      join_filter:
        {&Selecto.filter(&1, {"invoices.amount", {:gt, 0}}),
         "SELECT a.id FROM accounts a JOIN invoices i ON i.account_id = a.id WHERE a.tenant_id = 1 AND i.org_id = 1"},
      deeper_join:
        {&Selecto.select(&1, ["regions.bills.amount"]),
         "SELECT a.id, i.amount FROM accounts a LEFT JOIN regions r ON r.account_id = a.id LEFT JOIN invoices i ON i.account_id = r.account_id AND i.org_id = 1 WHERE a.tenant_id = 1"},
      related_exists:
        {&Selecto.filter(&1, Expr.related_exists("invoices")),
         "SELECT a.id FROM accounts a WHERE a.tenant_id = 1 AND EXISTS (#{amounts})"},
      negated_exists:
        {&Selecto.filter(&1, Expr.not(Expr.related_exists("invoices"))),
         "SELECT a.id FROM accounts a WHERE a.tenant_id = 1 AND NOT EXISTS (#{amounts})"},
      deeper_exists:
        {&Selecto.filter(&1, Expr.related_exists("regions.bills")),
         "SELECT a.id FROM accounts a WHERE a.tenant_id = 1 AND EXISTS (SELECT 1 FROM regions r JOIN invoices i ON i.account_id = r.account_id WHERE r.account_id = a.id AND i.org_id = 1)"},
      aggregate:
        {&Selecto.select(&1, ["billed"]),
         "SELECT a.id, (SELECT sum(i.amount) FROM invoices i WHERE i.account_id = a.id AND i.org_id = 1) FROM accounts a WHERE a.tenant_id = 1"},
      bridge:
        {&Selecto.select(&1, ["labels.id"]),
         "SELECT a.id, l.label_id FROM accounts a LEFT JOIN account_labels l ON l.account_id = a.id AND l.org_id = 1 WHERE a.tenant_id = 1"},
      bridge_exists:
        {&Selecto.filter(&1, Expr.related_exists("labels")),
         "SELECT a.id FROM accounts a WHERE a.tenant_id = 1 AND EXISTS (SELECT 1 FROM account_labels l WHERE l.account_id = a.id AND l.org_id = 1)"}
    ]
  end

  # The collections answer JSON; only the amounts in them matter here.
  defp collections do
    [
      related_rows:
        &Selecto.select(&1, [Expr.as(Expr.related_rows("invoices", ["amount"]), "rows")]),
      subselect: &Selecto.subselect(&1, ["invoices.amount"])
    ]
  end

  defp limited(context, filter \\ {"tenant_id", 1}),
    do: context |> ledgers(nil) |> Selecto.Tenant.require_tenant_filter(filter)

  test "a root that declares its tenant field binds everything it reaches", context do
    bound = context |> ledgers(:tenant_id) |> Selecto.with_tenant(1)

    for {reach, {read, sql}} <- reaches() do
      assert {reach, bound |> read.() |> rows()} == {reach, sql_rows(context, sql)}
    end

    for {reach, read} <- collections() do
      answer = bound |> read.() |> rows() |> inspect()
      assert answer =~ ~r/\b5\b/, "#{reach}"
      refute answer =~ ~r/\b(15|99)\b/, "#{reach}"
    end

    # An aggregate or a bridged column is written once in SELECT and once in
    # GROUP BY: the tenant it carries must not tell the two apart.
    for field <- ["billed", "labels.id"], group <- [field, {:rollup, [field]}] do
      query =
        bound |> Selecto.replace_select([field, {:count, "id"}]) |> Selecto.group_by([group])

      assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
      tenant_rows = rows |> Enum.reject(&(tl(&1) == [3])) |> Enum.map(&List.last/1)
      assert Enum.sum(tenant_rows) == 3
    end
  end

  test "a required filter on a root without a tenant field reaches no tenant relation", context do
    reads = Enum.map(reaches(), fn {reach, {read, _sql}} -> {reach, read} end) ++ collections()

    for {reach, read} <- reads,
        filter <- [{"tenant_id", 1}, {"tenant_id", {:in, [1, 2]}}, {"total", 10}] do
      assert {:error, %Selecto.Error{code: :missing_tenant_scope} = error} =
               context |> limited(filter) |> read.() |> Selecto.execute(),
             "#{reach}"

      assert error.message =~ ~s(source.tenant_field on the domain "Ledgers"), "#{reach}"
    end

    # Shared relations and the root itself stay readable.
    assert ids(limited(context, {"tenant_id", {:in, [1, 2]}})) == [1, 2, 3, 4]

    assert rows(context |> limited() |> Selecto.select(["regions.id"])) ==
             sql_rows(
               context,
               "SELECT a.id, r.id FROM accounts a LEFT JOIN regions r ON r.account_id = a.id WHERE a.tenant_id = 1"
             )
  end

  test "such a query combines with no tenant query", context do
    for operation <- [:union, :intersect, :except],
        sibling <- [accounts(context), context |> accounts() |> Selecto.with_tenant(2)],
        operands <- [[limited(context), sibling], [sibling, limited(context)]] do
      error = assert_raise Selecto.PolicyViolation, fn -> apply(Selecto, operation, operands) end
      assert error.type == :mixed_tenant_scopes
    end

    same = Selecto.union(limited(context), limited(context))
    assert ids(same) == sql_ids(context, "SELECT id FROM accounts WHERE tenant_id = 1")

    for {_kind, {nest, _ids}} <- Keyword.drop(nestings(), [:greater_than_all]) do
      assert_refused(fn -> nest.(limited(context), invoices(context)) end)

      assert_refused(fn ->
        nest.(limited(context), context |> invoices() |> Selecto.with_tenant(1))
      end)
    end

    # Nested, its limit on the undeclared column is compared with the outer one.
    within = fn tenant ->
      context
      |> accounts()
      |> Selecto.with_tenant(tenant)
      |> Selecto.filter(Expr.subquery_in("id", limited(context)))
    end

    assert_refused(fn -> within.(2) end, :tenant_scope_mismatch)
    assert ids(within.(1)) == sql_ids(context, "SELECT id FROM accounts WHERE tenant_id = 1")
  end

  test "a retarget bound after it was made reads the same alone and nested", context do
    late = context |> ledgers(:tenant_id) |> Selecto.retarget(:invoices) |> column("account_id")
    late = Selecto.with_tenant(late, 1)
    assert ids(late) == sql_ids(context, "SELECT account_id FROM invoices WHERE org_id = 1")

    assert ids(
             context
             |> accounts()
             |> Selecto.with_tenant(1)
             |> Selecto.filter(Expr.subquery_in("id", late))
           ) == [1]
  end

  test "the tenants a user may see are read from a list or a shared domain", context do
    outer = accounts(context)
    nested = context |> invoices() |> column("account_id") |> Selecto.with_tenant(1)

    by_tenant = fn source -> Selecto.filter(outer, Expr.subquery_in("tenant_id", source)) end

    # regions stands for a membership table: its ids are the visible tenants.
    visible = context |> regions() |> column("id") |> Selecto.filter({"account_id", 1})
    expected = sql_ids(context, "SELECT id FROM accounts WHERE tenant_id IN (1)")
    assert ids(by_tenant.(visible)) == expected
    assert ids(Selecto.filter(outer, {"tenant_id", {:in, [1]}})) == expected

    error =
      assert_refused(fn ->
        visible |> by_tenant.() |> Selecto.filter(Expr.subquery_in("id", nested))
      end)

    assert error.message =~ "list of their ids"
    assert error.message =~ "declares no tenant_field"
  end

  test "ordinary tenant filters on set operands do not constrain the others", context do
    one = context |> accounts() |> Selecto.filter({"tenant_id", 1})
    two = context |> accounts() |> Selecto.filter({"tenant_id", 2})
    all = context |> invoices() |> column("account_id")

    for {operation, left, right, sql} <- [
          {:union, one, two,
           "SELECT id FROM accounts WHERE tenant_id = 1 UNION SELECT id FROM accounts WHERE tenant_id = 2"},
          {:union, two, one,
           "SELECT id FROM accounts WHERE tenant_id = 2 UNION SELECT id FROM accounts WHERE tenant_id = 1"},
          {:union, one, all,
           "SELECT id FROM accounts WHERE tenant_id = 1 UNION SELECT account_id FROM invoices"}
        ] do
      assert ids(apply(Selecto, operation, [left, right])) == sql_ids(context, sql)
    end

    # These compare the rows of both, which may be of two tenants.
    for {operation, left, right} <- [
          {:except, one, all},
          {:except, all, two},
          {:intersect, one, all}
        ],
        do: assert_unpaired(apply(Selecto, operation, [left, right]))
  end

  test "a read inside a CTE builder is a query of its own", context do
    test = self()

    body = fn ->
      send(test, {:read, ids(context |> invoices() |> column("id"))})
      context |> invoices() |> column("account_id") |> Selecto.with_tenant(1)
    end

    query =
      context
      |> accounts()
      |> Selecto.with_cte("billed", body,
        columns: ["account_id"],
        join: [type: :inner, owner_key: :id, related_key: :account_id, fields: :infer]
      )
      |> Selecto.with_tenant(1)

    assert ids(query) == [1]
    assert_received {:read, [1, 2, 3]}
  end

  test "ids that the column type makes equal are the same tenant", context do
    for {outer, nested} <- [{1, "1"}, {"1", 1}], {_kind, {nest, expected}} <- nestings() do
      query =
        context
        |> accounts()
        |> Selecto.with_tenant(outer)
        |> nest.(context |> invoices() |> Selecto.with_tenant(nested))

      assert ids(query) == expected
    end
  end

  test "a domain with a second tenant column compares the attached tenant", context do
    outer =
      accounts_domain()
      |> Map.put(:writes, %{scope: %{tenant: %{field: "parent_id"}}})
      |> Selecto.configure!(context.connection, adapter: Adapter)
      |> column("id")
      |> Selecto.with_tenant(1)

    nest = &Selecto.filter(outer, Expr.subquery_in("id", column(&1, "account_id")))
    assert ids(nest.(context |> invoices() |> Selecto.with_tenant(1))) == [1]

    assert_refused(
      fn -> nest.(context |> invoices() |> Selecto.with_tenant(2)) end,
      :tenant_scope_mismatch
    )
  end

  test "an outer OR scope accepts no nested query, not even under the same filter", context do
    either = {:or, [{"tenant_id", 2}, {"total", 10}]}
    nested = context |> accounts() |> Selecto.filter(either)
    nest = &Selecto.filter(&1, Expr.subquery_in("id", nested))

    assert_refused(fn -> context |> accounts() |> Selecto.filter(either) |> nest.() end)

    assert_refused(fn ->
      context |> accounts() |> nest.() |> Selecto.filter(either) |> Selecto.to_sql()
    end)
  end

  # Limits on a tenant column, with the condition each writes.
  defp limit_forms do
    [
      {nil, "true"},
      {1, "C = 1"},
      {2, "C = 2"},
      {"1", "C = 1"},
      {{:in, [1]}, "C = 1"},
      {{:in, [1, 2]}, "C IN (1, 2)"},
      {{:gt, 0}, "C > 0"},
      {{:lte, 1}, "C <= 1"},
      {{:between, 1, 1}, "C BETWEEN 1 AND 1"},
      {{:!=, 2}, "C <> 2"},
      {:not_null, "C IS NOT NULL"}
    ]
  end

  defp limit(query, _column, nil), do: query

  defp limit(query, _column, id) when is_integer(id) or is_binary(id),
    do: Selecto.with_tenant(query, id)

  defp limit(query, column, value),
    do: Selecto.Tenant.require_tenant_filter(query, column, value)

  test "whatever limits both queries, an answer holds no tenant the outer one excludes",
       context do
    results =
      for {outer, outer_sql} <- limit_forms(), outer, {inner, inner_sql} <- limit_forms() do
        accounts = context |> accounts() |> limit("tenant_id", outer)
        invoices = context |> invoices() |> column("account_id") |> limit("org_id", inner)
        accounts_where = String.replace(outer_sql, "C", "tenant_id")
        invoices_where = String.replace(inner_sql, "C", "org_id")

        # The tenants the inner query reads and the outer one excludes.
        outside =
          sql_ids(context, """
          SELECT DISTINCT org_id FROM invoices WHERE #{invoices_where}
            AND NOT #{String.replace(outer_sql, "C", "org_id")}
          """)

        nested = fn -> Selecto.filter(accounts, Expr.subquery_in("id", invoices)) end
        union = fn -> Selecto.union(accounts, invoices, all: true) end

        for {build, sql} <- [
              {nested,
               "SELECT id FROM accounts WHERE #{accounts_where} AND id IN (SELECT account_id FROM invoices WHERE #{invoices_where})"},
              {union,
               "SELECT id FROM accounts WHERE #{accounts_where} UNION ALL SELECT account_id FROM invoices WHERE #{invoices_where}"}
            ] do
          try do
            case Selecto.execute(build.()) do
              {:error, %Selecto.Error{details: %{code: :missing_tenant_scope}}} ->
                :refused

              {:ok, {rows, _columns, _aliases}} ->
                assert outside == [], "#{inspect(outer)} accepts #{inspect(inner)}"
                assert rows |> Enum.map(&hd/1) |> Enum.sort() == sql_ids(context, sql)
                :accepted
            end
          rescue
            _refusal in [Selecto.Builder.ScopeRefusal, Selecto.PolicyViolation] -> :refused
          end
        end
      end

    assert %{accepted: accepted, refused: refused} =
             results |> List.flatten() |> Enum.frequencies()

    assert accepted > 20 and refused > 100
  end

  describe "a table with two tenant columns" do
    defp families(%{connection: connection}, extra \\ %{}) do
      accounts_domain()
      |> Map.put(:writes, %{scope: %{tenant: %{field: "parent_id"}}})
      |> Map.merge(extra)
      |> Selecto.configure!(connection, adapter: Adapter)
      |> column("id")
    end

    defp child_of(query, parent),
      do: Selecto.Tenant.require_tenant_filter(query, "parent_id", parent)

    test "needs a limit on each that the other query limits", context do
      outer = context |> families() |> Selecto.with_tenant(1) |> child_of(1)
      one = context |> families() |> Selecto.with_tenant(1)
      nest = &Selecto.filter(outer, Expr.subquery_in("id", &1))

      error = assert_refused(fn -> nest.(one) end)
      assert error.message =~ ~s(has no tenant on its column "parent_id")
      assert_refused(fn -> nest.(child_of(families(context), 1)) end)
      assert_refused(fn -> nest.(child_of(one, 2)) end, :tenant_scope_mismatch)
      assert ids(nest.(child_of(one, 1))) == [2]

      for operands <- [[outer, one], [one, outer]] do
        assert_raise Selecto.PolicyViolation, fn -> apply(Selecto, :union, operands) end
      end

      assert ids(Selecto.union(outer, child_of(one, 1))) == [2]
    end

    test "holds the members its domain declares to each column that is limited", context do
      counted = %{"as" => "n", "aggregate" => "count"}

      extra = %{
        schemas: %{kin: domain("", "accounts", :tenant_id, [:id, :tenant_id, :parent_id]).source},
        query_members: %{
          ctes: %{
            kin: %{
              source: "kin",
              query: %{"select" => ["id", counted], "group_by" => ["id"]},
              join: %{owner_key: "id", related_key: "id", type: "inner"}
            }
          },
          laterals: %{
            latest: %{
              source: "kin",
              query: %{"select" => ["id"], "order_by" => [["id", "desc"]], "limit" => 1},
              correlations: %{id: "id"},
              join_type: "inner"
            }
          }
        }
      }

      limit = &(&1 |> Selecto.with_tenant(1) |> child_of(2))

      for member <- [&Selecto.with_cte(&1, :kin), &Selecto.with_lateral(&1, :latest)] do
        families = families(context, extra)
        own = Selecto.with_tenant(families, 1)

        assert ids(member.(own)) ==
                 sql_ids(context, "SELECT id FROM accounts WHERE tenant_id = 1")

        # The member is held to the tenant, as a joined relation is.
        {sql, params} = own |> member.() |> Selecto.to_sql()
        assert params |> Enum.sort() |> Enum.take(2) == [1, 1]
        assert sql |> String.split(~r/tenant_id = \$/) |> length() == 3

        # It neither selects the second column nor compares it, so a limit there refuses it.
        assert_refused(fn -> families |> limit.() |> member.() |> Selecto.to_sql() end)
        assert_refused(fn -> families |> member.() |> limit.() |> Selecto.to_sql() end)
      end

      # A definition of the same table with the second column alone would leave out the tenant.
      second = put_in(extra, [:schemas, :kin, :tenant_field], "parent_id")
      error = assert_raise Selecto.Error, fn -> families(context, second) end
      assert [%{code: :invalid_tenant_field}] = error.details.errors
    end
  end

  test "a narrower limit after a retarget is the intersection", context do
    for wide <- [
          &Selecto.Tenant.require_tenant_filter(&1, "tenant_id", {:in, [1, 2]}),
          &Selecto.filter(&1, {"tenant_id", {:in, [1, 2]}})
        ],
        narrow <- [&Selecto.with_tenant(&1, 1), &Selecto.filter(&1, {"org_id", 1})] do
      query =
        context
        |> ledgers(:tenant_id)
        |> wide.()
        |> Selecto.retarget(:invoices)
        |> column("id")
        |> narrow.()

      assert ids(query) ==
               sql_ids(context, """
               SELECT id FROM invoices WHERE org_id = 1
                 AND account_id IN (SELECT id FROM accounts WHERE tenant_id IN (1, 2))
               """)
    end
  end

  test "a host limit on a joined tenant column reaches what is nested", context do
    outer =
      context
      |> ledgers(:tenant_id)
      |> Selecto.Tenant.require_tenant_filter("invoices.org_id", 1)

    nest = &Selecto.filter(outer, Expr.subquery_in("id", column(&1, "account_id")))
    assert_refused(fn -> nest.(invoices(context)) end)

    assert_refused(
      fn -> nest.(context |> invoices() |> Selecto.with_tenant(2)) end,
      :tenant_scope_mismatch
    )

    # The limit is on the joined table: it does not say whose the ledger is.
    assert_unpaired(nest.(context |> invoices() |> Selecto.with_tenant(1)))
  end

  test "a filter the host applies as its read boundary limits a root without a tenant field",
       context do
    {:ok, scoped} =
      context
      |> ledgers(nil)
      |> Selecto.filter({"tenant_id", 1})
      |> Selecto.Tenant.require_read_boundary()

    assert ids(scoped) == [1, 2, 3]

    for {reach, {read, _sql}} <- reaches() do
      assert {:error, %Selecto.Error{code: :missing_tenant_scope} = error} =
               scoped |> read.() |> Selecto.execute(),
             "#{reach}"

      assert error.message =~ ~s(source.tenant_field on the domain "Ledgers"), "#{reach}"
    end
  end

  test "a tenant attached to a shared root binds the bridge of related_exists", context do
    link = %{
      queryable: :labels,
      field: :labels,
      owner_key: :account_id,
      related_key: :id,
      through: %{table: "account_labels", owner_key: :account_id, related_key: :label_id}
    }

    regions =
      regions_domain()
      |> put_in([:source, :associations], %{labels: link})
      |> Map.put(:schemas, %{
        labels: domain("", "labels", nil, [:id]).source,
        account_labels:
          domain("", "account_labels", :org_id, [:account_id, :label_id, :org_id]).source
      })
      |> Map.put(:joins, %{labels: %{type: :left, name: "labels"}})
      |> RefusedDomains.refused!(context.connection, adapter: Adapter)
      |> column("id")
      |> Selecto.filter(Expr.related_exists("labels"))

    assert regions |> Selecto.with_tenant(@org_id) |> ids() ==
             sql_ids(context, """
             SELECT r.id FROM regions r WHERE EXISTS (
               SELECT 1 FROM account_labels l WHERE l.account_id = r.account_id AND l.org_id = 1)
             """)
  end

  describe "a relation whose column is only called like the tenant" do
    setup context do
      fields = [:id, :owner_id, :tenant_id, :account_id]

      shipped = fn source ->
        Map.put(source, :associations, %{
          shipments: %{
            queryable: :shipments,
            field: :shipments,
            owner_key: if(source.source_table == "accounts", do: :id, else: :account_id),
            related_key: :account_id,
            cardinality: :many
          }
        })
      end

      # The same domains, with the shipments' tenant declared and not.
      domains = fn tenant_field ->
        shipments = domain("Shipments", "shipments", tenant_field, fields)

        shipping = fn domain ->
          domain
          |> Map.update!(:source, shipped)
          |> Map.put(:schemas, %{shipments: shipments.source})
          |> Map.put(:joins, %{shipments: %{type: :left, name: "shipments"}})
        end

        {shipping.(accounts_domain()), shipping.(regions_domain()), shipments}
      end

      connection = context.connection
      %{domains: domains, open: &Selecto.configure!(&1, connection, adapter: Adapter)}
    end

    # Pairs of an account and its shipments, as a nested query may give them.
    defp shipments_cte(outer, nested) do
      outer
      |> Selecto.with_cte("shipped", fn -> nested end,
        columns: ["account_id", "shipment_id"],
        join: [type: :left, owner_key: :id, related_key: :account_id, fields: :infer]
      )
      |> Selecto.select(["id", "shipped.shipment_id"])
      |> pairs()
    end

    defp pairs(query) do
      assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
      Enum.sort(rows)
    end

    test "gives the same rows in a join and in every nested query", context do
      {accounts, _regions, shipments} = context.domains.(:owner_id)
      outer = accounts |> context.open.() |> Selecto.with_tenant(1)
      plain = outer |> Selecto.select(["id", "shipments.id"]) |> pairs()
      assert plain == [[1, 1], [1, 2], [2, 3], [3, nil]]

      bound = shipments |> context.open.() |> Selecto.with_tenant(1)
      columns = &[Expr.as("account_id", "account_id"), Expr.as(&1, "shipment_id")]
      assert shipments_cte(outer, Selecto.select(bound, columns.("id"))) == plain

      assert shipments_cte(
               outer,
               outer |> Selecto.retarget("shipments") |> Selecto.select(columns.("id"))
             ) == plain

      used = &Selecto.filter(column(outer, "id"), Expr.subquery_in("id", &1))
      assert ids(used.(column(bound, "account_id"))) == [1, 2]
    end

    test "is refused in a nested query where its tenant is not declared", context do
      {accounts, regions, shipments} = context.domains.(nil)
      outer = accounts |> context.open.() |> Selecto.with_tenant(1) |> column("id")

      # The outer query's own join is as it was.
      assert outer |> Selecto.select(["shipments.id"]) |> pairs() == [
               [1, 1],
               [1, 2],
               [2, 3],
               [3, 4]
             ]

      joined = regions |> context.open.() |> Selecto.select(["shipments.account_id"])

      for nested <- [shipments |> context.open.() |> column("account_id"), joined] do
        error =
          assert_refused(fn ->
            outer |> Selecto.filter(Expr.subquery_in("id", nested)) |> Selecto.to_sql()
          end)

        assert error.message =~ "tenant_field"
        refute error.message =~ "require_tenant_filter"
      end
    end
  end

  defp domain(name, table, tenant_field, fields) do
    source = %{
      source_table: table,
      primary_key: :id,
      fields: fields,
      redact_fields: [],
      columns: Map.new(fields, &{&1, %{type: :integer}}),
      associations: %{}
    }

    source = if tenant_field, do: Map.put(source, :tenant_field, tenant_field), else: source
    %{name: name, source: source, schemas: %{}, joins: %{}}
  end

  defp accounts_domain,
    do: domain("Accounts", "accounts", :tenant_id, [:id, :tenant_id, :parent_id, :total])

  defp invoices_domain,
    do: domain("Invoices", "invoices", :org_id, [:id, :org_id, :account_id, :amount])

  defp regions_domain, do: domain("Regions", "regions", nil, [:id, :account_id])
end
