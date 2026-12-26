Code.require_file("test/support/refused_domains.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.TenantRuleRandomIntegrationTest do
  @moduledoc """
  Whatever a limited query nests, joins or combines, its answer is the one that
  a database holding nothing but the rows it may see would give. The queries are
  random, from a fixed seed; a refusal is an answer too, but not to all of them.
  Where one tenant is left, the same query without any limit must find those rows
  there as well, or a limit held back rows that may be seen.
  """
  use ExUnit.Case, async: false

  alias Selecto.Expr
  alias Selecto.Tenant
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres
  @seed 20_261_218
  @queries 1200
  @depth 2
  @refusals [:missing_tenant_scope, :tenant_scope_ambiguous, :tenant_scope_mismatch]

  # {columns, tenant_field, writes.scope.tenant field}. The tenant of `swapped`
  # is in the column that is called `site` elsewhere. A name can also mean
  # something else: the `site` of `named` and the `tenant` of `carried`, which the
  # domain does not declare. Nor does it declare the `tenant` of `loose`, which is
  # one. A row of `org` or `agency` is a tenant: its tenant field is `id`, the
  # primary key of every table but `agency`.
  @tables [
    two: {[:tenant, :site], :tenant, :site},
    swapped: {[:tenant, :site], :site, :tenant},
    one: {[:tenant], :tenant, nil},
    renamed: {[:org], :org, nil},
    named: {[:org, :site], :org, nil},
    carried: {[:org, :tenant], :org, nil},
    written: {[:tenant], :tenant, :tenant},
    loose: {[:tenant], nil, nil},
    org: {[], :id, nil},
    agency: {[:uid], :id, nil},
    shared: {[], nil, nil}
  ]
  @limited [:two, :two, :swapped, :one, :one, :renamed, :org, :agency]
  @nested [:two, :two, :swapped, :one, :renamed, :named, :carried, :carried, :written] ++
            [:loose, :org, :agency, :shared]

  # What may be seen, as filters of a query and as SQL of its own.
  @forms [
    id: {[7], "IN (7)"},
    list: {[{:in, [7, 8]}], "IN (7, 8)"},
    both: {[{:in, [7, 8]}, {:in, [7, 9]}], "IN (7)"},
    above: {[{:gt, 7}], "> 7"},
    unequal: {[{:in, [7, 8]}, {:!=, 7}], "IN (8)"},
    settled: {[7, {:gt, 5}, {:!=, 9}], "IN (7)"},
    emptied: {[7, {:!=, 7}], "IN (7)"},
    present: {[:not_null], "IS NOT NULL"}
  ]
  @single [:id, :both, :unequal, :settled]

  setup_all do
    schema = "selecto_rule_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))

    for part <- ["full", "seen"] do
      exec!(admin, "CREATE SCHEMA #{schema}_#{part}")

      for {table, {columns, _field, _scope}} <- @tables do
        columns = Enum.map_join(columns, &", #{&1} int")
        exec!(admin, "CREATE TABLE #{schema}_#{part}.#{table}_rows (id int, link int#{columns})")
      end
    end

    # Every tenant and no tenant, with every site and none, under two links.
    for {table, {columns, _field, _scope}} <- @tables do
      values = Enum.map_join(columns, &", #{held(table, &1)}")

      exec!(admin, """
      INSERT INTO #{schema}_full.#{table}_rows
      SELECT row_number() OVER (ORDER BY link, tenant, site), link#{values}
      FROM (VALUES (1), (2)) AS l(link),
           (VALUES (7), (8), (9), (NULL)) AS t(tenant),
           (VALUES (7), (8), (9), (NULL)) AS s(site)
      """)
    end

    [full, seen] =
      for part <- ["full", "seen"] do
        {:ok, connection} =
          ConnectionOptions.options()
          |> Keyword.put(:pool_size, 1)
          |> Keyword.put(:parameters, search_path: "#{schema}_#{part}")
          |> Adapter.connect()

        connection
      end

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      for part <- ["full", "seen"], do: exec!(admin, "DROP SCHEMA #{schema}_#{part} CASCADE")
    end)

    %{admin: admin, schema: schema, full: full, seen: seen}
  end

  # What the column holds: the tenant, or anything else.
  defp held(:carried, :tenant), do: "site"
  defp held(_table, :org), do: "tenant"
  defp held(_table, :uid), do: "site"
  defp held(_table, column), do: column

  defp exec!(connection, sql), do: {:ok, _} = Adapter.execute(connection, sql, [], [])

  @tag timeout: 300_000
  test "a random query reads no row that its limit excludes", context do
    answers =
      for number <- 1..@queries do
        {{root, limits}, answer} = answer(context.full, number)

        with {:ok, rows} <- answer do
          keep(context, root, limits)
          assert {_limits, {:ok, ^rows}} = answer(context.seen, number), "query #{number}"

          if limits |> Map.values() |> Enum.all?(&(&1 in @single)),
            do: unlimited(context, number, rows),
            else: :read
        else
          {:refused, _code} -> :refused
        end
      end

    # Enough of both, so that neither the rule nor the rows go untested.
    assert %{read: read, same: same, refused: refused} = Enum.frequencies(answers)
    assert read + same > 300
    assert same > 200
    assert refused > 300
  end

  # Among the rows of one tenant its limits change nothing, so a row that is
  # missing was dropped by a limit on the wrong column. Without a limit, a filter
  # on the key of `org` is one on its tenant, and can be refused as such.
  defp unlimited(context, number, rows) do
    case answer(context.seen, number, false) do
      {_limits, {:ok, all}} ->
        assert all == rows, "query #{number} without limits"
        :same

      {_limits, {:refused, _error}} ->
        :read
    end
  end

  # Leaves the rows that the limits of the root admit, each on the column of its
  # role. The tenant of `loose` goes by the column of that name in the root, and so do
  # both columns of a table where the root has the same two.
  defp keep(%{admin: admin, schema: schema}, root, limits) do
    for {table, _declared} <- @tables do
      conditions =
        for {role, column} <- roles(table, root),
            form = limits[role],
            do: "#{column} #{condition(form)}"

      exec!(admin, "TRUNCATE #{schema}_seen.#{table}_rows")

      exec!(admin, """
      INSERT INTO #{schema}_seen.#{table}_rows
      SELECT * FROM #{schema}_full.#{table}_rows
      WHERE #{Enum.join(["true" | conditions], " AND ")}
      """)
    end
  end

  @pair [:two, :swapped]
  defp roles(:loose, root), do: Enum.filter(roles(root), &match?({_role, :tenant}, &1))
  defp roles(table, root) when table in @pair and root in @pair, do: roles(root)
  defp roles(table, _root), do: roles(table)

  defp condition(form), do: @forms[form] |> elem(1)

  defp roles(table) do
    case @tables[table] do
      {_columns, nil, nil} -> []
      {_columns, field, field} -> [tenant: field]
      {_columns, field, nil} -> [tenant: field]
      {_columns, field, scope} -> [tenant: field, site: scope]
    end
  end

  # The same number gives the same query on either database, limited or not.
  defp answer(connection, number, limited? \\ true) do
    :rand.seed(:exsss, @seed * number)
    table = Enum.random(@limited)

    limits =
      for {role, _column} <- roles(table), role == :tenant or chance(0.5), into: %{} do
        {role, if(chance(0.7), do: :id, else: @forms |> Keyword.keys() |> Enum.random())}
      end

    result =
      try do
        query =
          query({connection, limited?}, table, limits, ["id", "link"], @depth, {true, limits})

        with {:ok, {rows, _columns, _aliases}} <- Selecto.execute(query),
             do: {:ok, Enum.sort(rows)}
      rescue
        error in [Selecto.Builder.ScopeRefusal, Selecto.PolicyViolation, Selecto.Retarget.Error] ->
          {:refused, error}

        error in Selecto.Error ->
          {:error, error}
      end

    case result do
      {:error, %{code: code} = error} when code in @refusals ->
        {{table, limits}, {:refused, error}}

      result ->
        {{table, limits}, result}
    end
  end

  defp chance(share), do: :rand.uniform() < share

  defp source(table) do
    {columns, field, _scope} = @tables[table]
    fields = [:id, :link | columns]

    associations =
      for {name, _declared} <- @tables, related?(table, name), into: %{} do
        {name, %{queryable: name, field: name, owner_key: :link, related_key: :link}}
      end

    source = %{
      source_table: "#{table}_rows",
      primary_key: if(table == :agency, do: :uid, else: :id),
      fields: fields,
      columns: Map.new(fields, &{&1, %{type: :integer}}),
      associations: associations
    }

    if field, do: Map.put(source, :tenant_field, field), else: source
  end

  # A domain with two tenant columns pairs them with its relations' by name.
  defp related?(table, name) when name in [:renamed, :named, :carried, :org, :agency],
    do: table not in [:two, :swapped]

  defp related?(_table, _name), do: true

  # `around` is whether the query stands alone, as each set operand does, and the
  # limits of the outermost one.
  defp query({connection, limited?} = reader, table, limits, columns, depth, around) do
    root = root(connection, table)
    limited = limit(root, table, limits)

    if(limited?, do: limited, else: root)
    |> reach(relations(table, around), columns)
    |> nest(reader, limits, columns, depth, elem(around, 1))
  end

  # `one` and `written` hold sites as far as `swapped` can tell. A join of one that stands
  # alone reads all of `loose`, as documented.
  defp relations(table, {alone?, _limits}) do
    unheld = if alone? and table == :swapped, do: [:one, :written], else: []
    unheld = if alone?, do: [:loose | unheld], else: unheld
    for {name, _declared} <- @tables, related?(table, name), name not in unheld, do: name
  end

  defp root(connection, table) do
    {_columns, _field, scope} = @tables[table]

    domain = %{
      name: to_string(table),
      source: source(table),
      schemas: Map.new(@tables, fn {name, _declared} -> {name, source(name)} end),
      joins:
        for(
          {name, _declared} <- @tables,
          related?(table, name),
          into: %{},
          do: {name, %{type: :left, name: "joined"}}
        )
    }

    domain =
      if scope, do: Map.put(domain, :writes, %{scope: %{tenant: %{field: scope}}}), else: domain

    # `loose` and `shared` lead to the tables of tenants, so the domain does not load. The
    # rule holds in the builders by itself.
    SelectoTest.RefusedDomains.refused!(domain, connection, adapter: Adapter)
  end

  # The tenant is attached or required, and a site is always required.
  defp limit(query, table, limits) do
    Enum.reduce(roles(table), query, fn {role, column}, query ->
      cond do
        is_nil(limits[role]) ->
          query

        role == :tenant and limits[role] == :id and chance(0.5) ->
          Selecto.with_tenant(query, 7)

        true ->
          filters = @forms[limits[role]] |> elem(0) |> Enum.map(&{to_string(column), &1})
          Tenant.require_tenant_filter(query, conjunction(filters, chance(0.3)))
      end
    end)
  end

  defp conjunction([filter], false), do: filter
  defp conjunction(filters, _deeper?), do: {:and, [{:and, filters}]}

  # Reads another table beside the query's own, or in its place.
  defp reach(query, relations, columns) do
    related = relations |> Enum.random() |> to_string()

    case :rand.uniform(8) do
      1 ->
        Selecto.select(query, List.replace_at(columns, -1, Expr.as("#{related}.id", "link")))

      2 ->
        query
        |> Selecto.filter(Expr.related_exists(related, {"id", {:gt, 20}}))
        |> Selecto.select(columns)

      3 ->
        query
        |> Selecto.filter(Expr.not(Expr.related_exists(related, {"id", {:lt, 4}})))
        |> Selecto.select(columns)

      4 ->
        query |> Selecto.retarget(related) |> Selecto.select(columns)

      _none ->
        Selecto.select(query, columns)
    end
  end

  defp nest(query, _reader, _limits, _columns, 0, _outermost), do: query

  defp nest(query, reader, limits, columns, depth, outermost) do
    nested = &nested(reader, limits, &1, depth - 1, {false, outermost})
    operand = fn -> nested(reader, limits, columns, depth - 1, {true, outermost}) end

    case :rand.uniform(8) do
      1 ->
        Selecto.filter(query, Expr.subquery_in("id", nested.(["id"])))

      2 ->
        Selecto.filter(query, Expr.not(Expr.subquery_in("id", nested.(["id"]))))

      3 ->
        single = nested(reader, limits, ["id"], 0, {false, outermost})
        Selecto.filter(query, {:exists, Selecto.filter(single, {"id", {:gt, 28}})})

      4 ->
        Selecto.join_subquery(query, :n, nested.(["id"]),
          type: :inner,
          on: [%{left: "id", right: "id"}]
        )

      5 ->
        Selecto.union(query, operand.())

      6 ->
        Selecto.except(query, operand.())

      _none ->
        query
    end
  end

  # Mostly limited as the query around it is, sometimes less or otherwise.
  defp nested(reader, limits, columns, depth, around) do
    limits =
      for {role, form} <- limits, chance(0.85), into: %{} do
        {role, if(chance(0.9), do: form, else: :list)}
      end

    query(reader, Enum.random(@nested), limits, columns, depth, around)
  end
end
