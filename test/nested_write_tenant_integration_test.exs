defmodule SelectoDBPostgreSQL.NestedWriteTenantIntegrationTest do
  @moduledoc """
  A nested write touches only children of its tenant and site, whichever way
  the host names the two.

  Line 1 is acme's at site S1. Each other line differs in the tenant, the site
  or both, and all hang on acme's order 1.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @site {"site_id", "S1"}

  setup_all do
    schema = "selecto_nested_write_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))

    for sql <- [
          "CREATE SCHEMA #{schema}",
          "CREATE TABLE #{schema}.orders (id int PRIMARY KEY, tenant_id text, site_id text, note text)",
          "CREATE TABLE #{schema}.lines (id int PRIMARY KEY, order_id int NOT NULL REFERENCES " <>
            "#{schema}.orders (id), tenant_id text, site_id text, note text, UNIQUE (tenant_id, site_id, id))"
        ],
        do: {:ok, _} = Adapter.execute(admin, sql, [], [])

    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP SCHEMA #{schema} CASCADE", [], [])
    end)

    %{db: db}
  end

  setup %{db: db} do
    sql(db, "TRUNCATE orders, lines")
    sql(db, "INSERT INTO orders VALUES (1, 'acme', 'S1', 'old')")

    sql(
      db,
      "INSERT INTO lines VALUES (1, 1, 'acme', 'S1', 'old'), (2, 1, 'acme', 'S2', 'old'), " <>
        "(3, 1, 'beta', 'S2', 'old'), (4, 1, 'beta', 'S1', 'old')"
    )

    :ok
  end

  for {limit, scopes} <- [
        # A host's tenant filters name the site themselves.
        with_tenant: [[], ["orders"], ["lines"], ["orders", "lines"]],
        context: [[], ["orders"], ["lines"], ["orders", "lines"]],
        option: [[], ["orders"], ["lines"], ["orders", "lines"]],
        require_tenant_filter: [[], ["orders"], ["lines"], ["orders", "lines"]],
        # A domain's filters are the site's where the order is written under it.
        domain: [["orders"], ["orders", "lines"]]
      ],
      scoped <- scopes do
    describe "a site from #{limit}, written under by #{inspect(scoped)}" do
      @describetag limit: limit, scoped: scoped

      test "a sync deletes only lines of both", %{db: db} = tags do
        assert {:ok, _result} = update(tags, [])
        assert List.flatten(sql(db, "SELECT id FROM lines ORDER BY id")) == [2, 3, 4]
      end

      test "a single update or delete changes no line outside", %{db: db} = tags do
        before = lines(db)

        for id <- [2, 3, 4],
            lines <- [
              [%{"id" => id, "note" => "taken"}],
              %{"mode" => "delta", "update" => [%{"id" => id, "note" => "taken"}]},
              %{"mode" => "delta", "delete" => [%{"id" => id}]}
            ] do
          assert {:error, %{type: :cardinality_mismatch}} = update(tags, lines)
          assert {lines, lines(db)} == {lines, before}
        end
      end

      test "an upsert changes and adds no line outside", %{db: db} = tags do
        before = lines(db)

        for {id, site} <- [{2, "S1"}, {2, "S2"}, {3, "S2"}, {4, "S1"}, {9, "S2"}] do
          line = %{"id" => id, "tenant_id" => "acme", "site_id" => site, "note" => "taken"}

          assert {id, site, {:error, _error}} =
                   {id, site, update(tags, %{"mode" => "delta", "upsert" => [line]})}

          assert lines(db) == before
        end
      end
    end
  end

  for {name, filter} <- [
        eq: {"site_id", {:eq, "S1"}},
        in: {"site_id", {:in, ["S1", "S9"]}},
        list: {"site_id", ["S1", "S9"]},
        unequal: {"site_id", {:!=, "S2"}},
        less: {"site_id", {:<, "S2"}},
        between: {"site_id", {:between, "S0", "S1"}},
        and: {:and, [{"site_id", "S1"}, {"tenant_id", "acme"}]},
        or: {:or, [{"site_id", "S1"}, {"site_id", "S9"}]},
        not: {:not, {"site_id", "S2"}}
      ] do
    @tag filter: filter
    test "with_tenant takes a filter of the form #{name}", %{db: db, filter: filter} do
      context = %{tenant_id: "acme", required_filters: [filter]}
      engine = [] |> orders() |> configure(db) |> Selecto.with_tenant(context)
      flat = engine |> Selecto.write() |> SelectoUpdato.update(%{"note" => "new"})

      create = &%{"mode" => "delta", "create" => [%{"id" => &1, "site_id" => &2}]}

      assert {:ok, _result} = flat |> SelectoUpdato.filter({"id", 1}) |> SelectoUpdato.execute()
      assert {:ok, _result} = write(engine, [%{"id" => 1, "note" => "new"}])
      assert {:error, _error} = write(engine, create.(8, "S2"))

      # PostgreSQL alone knows how the column orders text, so a new row under
      # a range is refused, as by a single insert.
      created = write(engine, create.(9, "S1"))

      if unquote(name) in [:less, :between],
        do: assert({:error, %{code: :query_rule_not_evaluable}} = created),
        else: assert({:ok, _result} = created)

      assert {:ok, _result} = write(engine, [])
      assert Enum.map(lines(db), &hd/1) == [2, 3, 4]
    end
  end

  test "an upsert of a child keeps to the tenant", %{db: db} do
    tags = %{db: db, limit: :tenant, scoped: []}
    upsert = &update(tags, %{"mode" => "delta", "upsert" => [Map.put(&1, "tenant_id", "acme")]})

    assert {:ok, _result} = upsert.(%{"id" => 1, "site_id" => "S1", "note" => "new"})
    assert {:ok, _result} = upsert.(%{"id" => 9, "site_id" => "S1", "note" => "new"})

    for {id, site} <- [{3, "S2"}, {4, "S1"}] do
      assert {:error, _error} = upsert.(%{"id" => id, "site_id" => site, "note" => "taken"})
    end

    assert [
             [1, "acme", "S1", "new"],
             [2, "acme", "S2", "old"],
             [3, "beta", "S2", "old"],
             [4, "beta", "S1", "old"],
             [9, "acme", "S1", "new"]
           ] = lines(db)
  end

  test "checks of a collection count none of another tenant's children", %{db: db} do
    create = %{"mode" => "delta", "create" => [%{"id" => 9, "site_id" => "S1", "note" => "new"}]}
    delete = &%{"mode" => "delta", "delete" => Enum.map(&1, fn id -> %{"id" => id} end)}
    count = &%{op: "collection.count", max: &1}
    unique = %{op: "collection.unique_by", paths: [[:note]]}

    # The tenant has lines 1 and 2, another one 3 and 4.
    for {check, lines, allowed?} <- [
          {%{write: %{max_items: 3}}, create, true},
          {%{write: %{max_items: 2}}, create, false},
          {%{write: %{min_items: 1}}, delete.([1]), true},
          {%{write: %{min_items: 1}}, delete.([1, 2]), false},
          {%{rules: [[count: [max: 3]]]}, create, true},
          {%{rules: [[count: [max: 2]]]}, create, false},
          {count.(3), create, true},
          {count.(2), create, false},
          {%{op: "collection.count", min: 1}, delete.([1, 2]), false},
          {unique, delete.([2]), true}
        ] do
      sql(db, "TRUNCATE orders, lines")
      sql(db, "INSERT INTO orders VALUES (1, 'acme', 'S1', 'old')")

      sql(
        db,
        "INSERT INTO lines VALUES (1, 1, 'acme', 'S1', 'old'), (2, 1, 'acme', 'S2', 'old'), " <>
          "(3, 1, 'beta', 'S2', 'old'), (4, 1, 'beta', 'S1', 'old')"
      )

      result = [] |> orders() |> checked(check) |> engine(db) |> write(lines)
      assert {check, lines, match?({:ok, _}, result)} == {check, lines, allowed?}

      unless allowed?, do: assert({check, line_ids(db)} == {check, [1, 2, 3, 4]})
    end
  end

  # The lines have no tenant of their own: theirs is that of their order.
  test "no write reaches the line of another tenant's order", %{db: db} do
    sql(db, "INSERT INTO orders VALUES (2, 'beta', 'S1', 'old')")
    sql(db, "INSERT INTO lines VALUES (5, 2, 'beta', 'S1', 'old')")
    before = lines(db)

    lines =
      "lines"
      |> domain(%{id: :integer, order_id: :integer, note: :string}, [])
      |> update_in([:source], &Map.delete(&1, :tenant_field))
      |> update_in([:writes], &Map.delete(&1, :scope))
      |> put_in([:writes, :operations, :upsert, :conflict_targets], [["id"]])

    orders = put_in(orders([]), [:writes, :relationships, :lines, :domain], lines)

    for engine <- [
          engine(orders, db),
          orders
          |> update_in([:writes], &Map.delete(&1, :scope))
          |> configure(db)
          |> Selecto.Tenant.require_tenant_filter({"tenant_id", "acme"})
        ] do
      for lines <- [
            [%{"id" => 5, "note" => "taken"}],
            %{"mode" => "delta", "upsert" => [%{"id" => 5, "note" => "taken"}]},
            %{"mode" => "delta", "update" => [%{"id" => 5, "note" => "taken"}]},
            %{"mode" => "delta", "delete" => [%{"id" => 5}]}
          ] do
        assert {lines, {:error, _error}} = {lines, write(engine, lines)}
        assert lines(db) == before
      end

      # Its own line can be upserted.
      own = %{"mode" => "delta", "upsert" => [%{"id" => 1, "note" => "old"}]}
      assert {:ok, _result} = write(engine, own)
    end
  end

  describe "a root and lines that declare different tenant fields" do
    setup %{db: db} do
      sql(db, "UPDATE orders SET site_id = 'acme'")
      :ok
    end

    test "a limit on the root's reaches the columns that a bound tenant does", %{db: db} do
      for field <- [:site_id, :tenant_id, nil], change <- ["update", "delete"] do
        engine = declared(:tenant_id, field) |> configure(db)
        bound = reached(db, Selecto.with_tenant(engine, "acme"), change)
        assert {field, bound} == {field, if(field == :site_id, do: [1], else: [1, 2])}

        for limit <- [:host_filter, :require_tenant_filter, :mark_host_scope],
            value <- ["acme", {:in, ["acme", "another"]}, {:!=, "beta"}] do
          limited = limit(engine, limit, {"tenant_id", value})

          assert {field, limit, value, reached(db, limited, change)} ==
                   {field, limit, value, bound}

          reset_lines(db)
          assert {:ok, _result} = limited |> write([])

          assert {field, limit, value, line_ids(db)} ==
                   {field, limit, value, [1, 2, 3, 4] -- bound}
        end
      end
    end

    test "a limit on the lines' alone is refused", %{db: db} do
      engine = declared(:site_id, :tenant_id) |> configure(db)

      for limit <- [:host_filter, :mark_host_scope],
          value <- ["acme", {:in, ["acme", "another"]}, {:!=, "beta"}] do
        limited = limit(engine, limit, {"tenant_id", value})

        for lines <- [
              [],
              %{"mode" => "delta", "update" => [%{"id" => 3, "note" => "taken"}]},
              %{"mode" => "delta", "delete" => [%{"id" => 3}]}
            ] do
          reset_lines(db)
          assert {:error, %{code: :unbound_child_tenant}} = limited |> write(lines)
          assert line_ids(db) == [1, 2, 3, 4]
        end

        # Beside a limit on the root's own, whose values the lines take on theirs when
        # the limit on their column is known to permit them.
        settled = limit(limited, limit, {"site_id", "acme"})
        permitted = if match?({:!=, _}, value), do: [], else: [1]
        assert {limit, value, reached(db, settled, "update")} == {limit, value, permitted}
        unsettled = limit(limited, limit, {"site_id", {:!=, "another"}})
        assert reached(db, unsettled, "update") == []
        # A bound tenant is known to be permitted in the same way.
        reset_lines(db)
        bound = limited |> Selecto.with_tenant("acme") |> write([])
        assert {value, match?({:ok, _result}, bound)} == {value, permitted != []}
        if permitted == [], do: assert(line_ids(db) == [1, 2, 3, 4])
      end

      # This one limits each child that has the column.
      limited = Selecto.Tenant.require_tenant_filter(engine, {"tenant_id", "acme"})
      assert reached(db, limited, "update") == [1, 2]
    end
  end

  defp update(%{db: db, limit: limit, scoped: scoped}, lines) do
    {engine, opts} = limited(limit, orders(scoped), db)
    write(engine, lines, opts)
  end

  defp write(engine, lines, opts \\ []) do
    engine
    |> Selecto.write()
    |> SelectoUpdato.update(%{"note" => "seen", "lines" => lines})
    |> SelectoUpdato.filter({"id", 1})
    |> SelectoUpdato.execute(engine, opts)
  end

  defp limited(:tenant, domain, db), do: {engine(domain, db), []}

  defp limited(:with_tenant, domain, db) do
    context = %{tenant_id: "acme", required_filters: [@site]}
    {domain |> configure(db) |> Selecto.with_tenant(context), []}
  end

  defp limited(:context, domain, db),
    do: {engine(domain, db), [context: %{required_filters: [@site]}]}

  defp limited(:option, domain, db), do: {engine(domain, db), [required_filters: [@site]]}

  defp limited(:domain, domain, db),
    do: {domain |> Map.put(:required_filters, [@site]) |> engine(db), []}

  defp limited(:require_tenant_filter, domain, db),
    do: {domain |> engine(db) |> Selecto.Tenant.require_tenant_filter(@site), []}

  defp checked(domain, %{op: _} = test) do
    Map.put(domain, :rules, %{
      schema: "selecto.data_rules.v1",
      definitions: %{lines: %{version: 1, test: test}},
      normalizers: %{},
      bindings: %{
        lines: %{
          subject: %{scope: :candidate, path: [:lines]},
          operations: [:update],
          rule: %{id: :lines, version: 1}
        }
      }
    })
  end

  defp checked(domain, check) do
    update_in(domain, [:writes, :relationships, :lines], fn lines ->
      Map.merge(lines, check, fn :write, old, new -> Map.merge(old, new) end)
    end)
  end

  # The lines that a write naming one of them changes or deletes.
  defp reached(db, engine, change) do
    for id <- 1..4,
        reset_lines(db),
        lines = %{"mode" => "delta", change => [%{"id" => id, "note" => "new"} |> line(change)]},
        match?({:ok, _result}, engine |> write(lines)),
        do: id
  end

  defp line(attrs, "delete"), do: Map.delete(attrs, "note")
  defp line(attrs, _change), do: attrs

  # Tenant and site of the four lines.
  defp reset_lines(db) do
    sql(db, "DELETE FROM lines")

    for {{tenant, site}, id} <-
          Enum.with_index(
            [{"acme", "acme"}, {"acme", "beta"}, {"beta", "beta"}, {"beta", "acme"}],
            1
          ) do
      sql(
        db,
        "INSERT INTO lines (id, order_id, tenant_id, site_id, note) " <>
          "VALUES (#{id}, 1, '#{tenant}', '#{site}', 'old')"
      )
    end
  end

  defp line_ids(db), do: List.flatten(sql(db, "SELECT id FROM lines ORDER BY id"))

  defp limit(engine, :mark_host_scope, filter),
    do: engine |> Selecto.filter(filter) |> Selecto.Tenant.mark_host_scope()

  defp limit(engine, function, filter), do: apply(Selecto.Tenant, function, [engine, filter])

  # Their write scopes left out, which need a bound tenant.
  defp declared(root, lines) do
    path = [:writes, :relationships, :lines, :domain]
    unscoped = fn domain -> update_in(domain, [:writes], &Map.delete(&1, :scope)) end
    domain = [] |> orders() |> unscoped.() |> update_in(path, unscoped)
    domain = put_in(domain, [:source, :tenant_field], root)

    if lines,
      do: put_in(domain, path ++ [:source, :tenant_field], lines),
      else: update_in(domain, path ++ [:source], &Map.delete(&1, :tenant_field))
  end

  defp engine(domain, db), do: domain |> configure(db) |> Selecto.with_tenant("acme")

  defp configure(domain, db), do: Selecto.configure!(domain, db, adapter: Adapter)

  defp lines(db), do: sql(db, "SELECT id, tenant_id, site_id, note FROM lines ORDER BY id")

  defp orders(scoped) do
    "orders"
    |> domain(%{id: :integer, tenant_id: :string, site_id: :string, note: :string}, scoped)
    |> put_in([:writes, :relationships], %{
      lines: %{
        writable: true,
        cardinality: :many,
        ownership: :owned,
        allowed_ops: [:insert, :update, :delete, :upsert],
        domain:
          domain(
            "lines",
            %{
              id: :integer,
              order_id: :integer,
              tenant_id: :string,
              site_id: :string,
              note: :string
            },
            scoped
          ),
        child_key: :order_id,
        parent_key: :id,
        strategy: :sync,
        identity_fields: [:id],
        delete_missing: true,
        write: %{modes: [:full_set, :delta], create: true, update: true, delete: true}
      }
    })
  end

  # The tables in `scoped` are written under the site, the others under the tenant.
  defp domain(table, types, scoped) do
    columns = Map.new(types, fn {name, type} -> {name, %{type: type}} end)
    enabled = %{enabled: true}

    %{
      name: table,
      source: %{
        source_table: table,
        primary_key: :id,
        tenant_field: :tenant_id,
        fields: Map.keys(columns),
        redact_fields: [],
        columns: columns,
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{
          insert: enabled,
          update: enabled,
          delete: enabled,
          upsert: %{enabled: true, conflict_targets: [["tenant_id", "site_id", "id"]]}
        },
        fields:
          Map.new(columns, fn {name, _} ->
            {name, %{insertable: true, updatable: name == :note}}
          end),
        scope: %{
          tenant: %{
            required: true,
            field: if(table in scoped, do: :site_id, else: :tenant_id)
          }
        }
      }
    }
  end

  defp sql(db, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(db, statement, [], [])
    rows
  end
end
