defmodule SelectoDBPostgreSQL.TenantWriteLimitsIntegrationTest do
  @moduledoc """
  A query limited to the tenants 7 and 8, with 7 excluded by another condition,
  changes and creates rows of tenant 8 only: whatever form the exclusion has,
  whoever sets the limit, and however the domain declares its tenant.
  """
  use ExUnit.Case, async: false

  alias Selecto.Tenant
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @listed {"t", {:in, [7, 8]}}
  @limits [
    unequal: [@listed, {"t", {:!=, 7}}],
    negated: [{:and, [@listed, {:not, {"t", 7}}]}],
    nested: [{:and, [{:and, [@listed]}, {:and, [{:not, {"t", 7}}]}]}],
    above: [@listed, {"t", {:gt, 7}}],
    either: [@listed, {:or, [{"t", 8}, {"id", {:gt, 9999}}]}],
    settled: [{:and, [@listed, {"t", 8}]}, {:or, [{"t", 8}, {"id", 3}]}]
  ]

  # {tenant_field, writes.scope.tenant field}
  @domains [
    read: {:t, nil},
    read_and_write: {:t, :s},
    write: {nil, :t},
    swapped: {:s, :t}
  ]

  setup_all do
    schema = "selecto_write_limits_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))

    for sql <- [
          "CREATE SCHEMA #{schema}",
          "CREATE TABLE #{schema}.held (id int PRIMARY KEY, t int, s int, v int, UNIQUE (id, t, s))",
          "CREATE TABLE #{schema}.parts (id int PRIMARY KEY, held_id int, t int, s int, v int)"
        ],
        do: exec!(admin, sql)

    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 1)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      exec!(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    %{connection: connection}
  end

  defp exec!(connection, sql) do
    {:ok, %{rows: rows}} = Adapter.execute(connection, sql, [], [])
    rows
  end

  defp domain(table, fields, {tenant_field, scope}, relationships \\ %{}) do
    source = %{
      source_table: table,
      primary_key: :id,
      fields: fields,
      columns: Map.new(fields, &{&1, %{type: :integer}}),
      associations: %{}
    }

    writes = %{
      enabled: true,
      operations: %{
        insert: %{enabled: true},
        update: %{enabled: true},
        upsert: %{enabled: true, conflict_targets: [[:id, :t, :s]]}
      },
      fields: Map.new(fields, &{&1, %{insertable: true, updatable: &1 != :id}}),
      relationships: relationships
    }

    %{
      name: table,
      source: if(tenant_field, do: Map.put(source, :tenant_field, tenant_field), else: source),
      schemas: %{},
      joins: %{},
      writes:
        if(scope,
          do: Map.put(writes, :scope, %{tenant: %{field: scope, required: true}}),
          else: writes
        )
    }
  end

  defp held(declared) do
    parts = domain("parts", [:id, :held_id, :t, :s, :v], declared)

    domain("held", [:id, :t, :s, :v], declared, %{
      parts: %{
        writable: true,
        cardinality: :many,
        ownership: :owned,
        allowed_ops: [:insert, :update],
        domain: parts,
        child_key: :held_id,
        parent_key: :id,
        strategy: :sync
      }
    })
  end

  defp limited(connection, declared, limit, source) do
    configure = &Selecto.configure!(&1, connection, adapter: Adapter)

    case source do
      :required ->
        declared |> held() |> configure.() |> add(limit, &Tenant.require_tenant_filter/2)

      :host ->
        declared |> held() |> configure.() |> add(limit, &Tenant.host_filter/2)

      :domain ->
        declared |> held() |> Map.put(:required_filters, limit) |> configure.()
    end
  end

  defp add(query, limit, fun), do: Enum.reduce(limit, query, &fun.(&2, &1))

  # The host's trusted tenant holds each column the domain declares as one. A
  # domain that declares it for writes only takes it on the write.
  defp operation(query, _declared, false), do: Selecto.write(query)

  defp operation(query, {nil, _scope}, true),
    do: query |> Selecto.write() |> SelectoUpdato.with_tenant(%{tenant_id: 8})

  defp operation(query, _declared, true), do: query |> Selecto.with_tenant(8) |> Selecto.write()

  # Row 1 is tenant 7's, and rows 3 and 4 are tenant 8's. Each of these would
  # change the first or leave another of tenant 7.
  defp escapes do
    [
      moves: &(&1 |> SelectoUpdato.update(%{t: 7}) |> SelectoUpdato.filter({"id", 3})),
      changes: &(&1 |> SelectoUpdato.update(%{v: 1}) |> SelectoUpdato.filter({"id", 1})),
      inserts: &SelectoUpdato.insert(&1, row(100, 7)),
      inserts_unnamed: &SelectoUpdato.insert(&1, Map.delete(row(100, 7), :t)),
      upserts_new: &(&1 |> SelectoUpdato.upsert(row(100, 7)) |> conflict()),
      upserts_theirs: &(&1 |> SelectoUpdato.upsert(row(1, 7)) |> conflict()),
      inserts_child: &SelectoUpdato.insert(&1, with_child(row(100, 8), row(100, 7))),
      inserts_parent: &SelectoUpdato.insert(&1, with_child(row(100, 7), row(100, 8))),
      adds_child:
        &(&1
          |> SelectoUpdato.update(with_child(%{v: 1}, row(100, 7)))
          |> SelectoUpdato.filter({"id", 3})),
      changes_child:
        &(&1
          |> SelectoUpdato.update(with_child(%{v: 1}, %{id: 1, v: 1}))
          |> SelectoUpdato.filter({"id", 3}))
    ]
  end

  defp permitted do
    [
      update: &(&1 |> SelectoUpdato.update(%{v: 1}) |> SelectoUpdato.filter({"id", 3})),
      insert: &SelectoUpdato.insert(&1, row(100, 8)),
      insert_child: &SelectoUpdato.insert(&1, with_child(row(100, 8), row(100, 8)))
    ]
  end

  defp row(id, tenant), do: %{id: id, t: tenant, s: 8, v: 1}
  defp with_child(row, child), do: Map.put(row, :parts, [child])

  defp conflict(operation), do: SelectoUpdato.conflict_target(operation, [:id, :t, :s])

  # What either table holds of tenant 7, or of no tenant at all.
  defp outside(connection) do
    for table <- ["held", "parts"],
        do: exec!(connection, "SELECT * FROM #{table} WHERE t IS DISTINCT FROM 8 ORDER BY id")
  end

  defp reset(connection) do
    exec!(connection, "TRUNCATE held, parts")
    exec!(connection, "INSERT INTO held VALUES (1, 7, 8, 0), (3, 8, 8, 0)")
    exec!(connection, "INSERT INTO parts VALUES (1, 3, 7, 8, 0)")
    outside(connection)
  end

  defp write(operation, build) do
    operation.() |> build.() |> SelectoUpdato.execute()
  rescue
    error -> {:error, error}
  end

  for {name, declared} <- @domains,
      source <- [:required, :host, :domain],
      trusted? <- [false, true] do
    test "#{name} tenant, #{source} limit#{if trusted?, do: ", trusted tenant"}", context do
      declared = unquote(Macro.escape(declared))

      # Where the write scope is a second column, an insert needs a limit on it.
      site = if elem(declared, 1) == :s, do: [{"s", 8}], else: []

      for {form, limit} <- @limits, limit = limit ++ site do
        query = fn ->
          context.connection
          |> limited(declared, limit, unquote(source))
          |> operation(declared, unquote(trusted?))
        end

        for {escape, build} <- escapes() do
          before = reset(context.connection)
          answer = write(query, build)
          assert outside(context.connection) == before, "#{form}, #{escape}: #{inspect(answer)}"
        end

        for {change, build} <- permitted() do
          before = reset(context.connection)
          answer = write(query, build)
          expected = permitted?(change, declared, form, unquote(source), unquote(trusted?))

          assert match?({:ok, _result}, answer) == expected,
                 "#{form}, #{change}: #{inspect(answer)}"

          assert outside(context.connection) == before
        end
      end
    end
  end

  # A condition that reads another column as well cannot hold for a child, and
  # needs not where one id settles the tenant. The trusted one settles it where
  # its column is the tenant field, or the only one.
  defp permitted?(:insert_child, {:s, :t}, :either, _source, _trusted?), do: false
  defp permitted?(:insert_child, _declared, :either, _source, false), do: false
  defp permitted?(_change, _declared, _form, _source, true), do: true
  # A write scope asks for a trusted tenant, and two required filters on the
  # tenant column do not name one.
  defp permitted?(_change, {_field, scope}, _form, _source, false) when scope != nil, do: false
  defp permitted?(_change, _declared, _form, :host, false), do: true
  defp permitted?(_change, _declared, form, _source, false), do: form not in [:unequal, :above]
end
