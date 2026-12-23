defmodule SelectoDBPostgreSQL.TypedWriteValuesIntegrationTest do
  @moduledoc "The text of a typed value is stored as that value, or refused before the write."
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @writes [:insert, :guarded_insert, :update, :upsert_new, :upsert_old] ++
            [:child_insert, :child_update]

  @valid [
    {:starts, "09:30:00", ~T[09:30:00.000000]},
    {:starts, ~T[09:30:00], ~T[09:30:00.000000]},
    {:day, "2026-02-28", ~D[2026-02-28]},
    {:amount, "12.3400", Decimal.new("12.3400")},
    {:amount, "-0.5", Decimal.new("-0.5")},
    {:amount, "1e3", Decimal.new("1000")},
    {:amount, Decimal.new("12.5"), Decimal.new("12.5")},
    {:amount, 12, Decimal.new("12")},
    {:size, 12, 12},
    {:active, true, true},
    {:ratio, 1.5, 1.5},
    {:ratio, 2, 2.0},
    {:doc, %{"a" => [1]}, %{"a" => [1]}},
    {:doc, ["x"], ["x"]},
    {:doc, "x", "x"},
    {:doc, 12, 12},
    {:sizes, [1, nil], [1, nil]},
    {:sizes, [], []},
    {:tags, ["x"], ["x"]}
  ]

  @invalid [
    starts: "25:99",
    starts: "",
    day: "2026-02-30",
    amount: "abc",
    amount: "12abc",
    amount: "",
    amount: "0x10",
    amount: true,
    amount: :one,
    amount: ~D[2026-01-12],
    size: "x",
    size: "12",
    size: "",
    size: true,
    size: 1.5,
    size: 3_000_000_000,
    active: "x",
    active: "true",
    active: 1,
    ratio: "x",
    ratio: true,
    note: 12,
    doc: %{"a" => {1, 2}},
    doc: {1, 2},
    sizes: ["x"],
    sizes: "x",
    sizes: 1,
    tags: [1]
  ]

  # A rule cannot be checked on a stored row with columns of these types.
  @unruled [:ratio, :doc, :sizes, :tags]

  setup_all do
    schema = "selecto_typed_values_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    sql(admin, "CREATE SCHEMA #{schema}")

    for {table, parent} <- [
          visits: "",
          slots: "parent_id int REFERENCES #{schema}.visits (id), "
        ] do
      sql(
        admin,
        "CREATE TABLE #{schema}.#{table} (id int PRIMARY KEY, #{parent}tenant_id text, " <>
          "note text, code text, starts time, day date, amount numeric, size int, active boolean, ratio float8, " <>
          "doc jsonb, sizes int[], tags text[], UNIQUE (tenant_id, code))"
      )
    end

    {:ok, db} =
      ConnectionOptions.options()
      |> Keyword.put(:pool_size, 2)
      |> Keyword.put(:parameters, search_path: schema)
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      sql(admin, "DROP SCHEMA #{schema} CASCADE")
    end)

    %{db: db}
  end

  test "a value of the type is stored", %{db: db} do
    for write <- @writes, {field, value, stored} <- @valid do
      assert {write, field, value, {:ok, _result}} =
               {write, field, value, write(db, write, field, value)}

      assert {write, field, value, same?(stored(db, write, field), stored)} ==
               {write, field, value, true}
    end
  end

  test "a value that is none is refused before it is stored", %{db: db} do
    for write <- @writes, {field, value} <- @invalid do
      assert {write, field, value, {:error, error}} =
               {write, field, value, write(db, write, field, value)}

      assert {write, field, value, code(error)} == {write, field, value, :invalid_value}

      assert {write, field, value, stored(db, write, field)} ==
               {write, field, value, untouched(write)}
    end
  end

  test "a missing value is stored as none", %{db: db} do
    for write <- @writes, field <- [:starts, :day, :amount] do
      assert {write, field, {:ok, _result}} = {write, field, write(db, write, field, nil)}
      assert {write, field, stored(db, write, field)} == {write, field, [[nil]]}
    end
  end

  test "a rule of the data sees each type as it is stored", %{db: db} do
    for {field, op, allowed, refused} <- [
          {:starts, "presence.required", ~T[09:30:00], nil},
          {:starts, "presence.required", "09:30:00", nil},
          {:day, "presence.required", "2026-02-28", nil},
          {:amount, "number.gt", "12.5", "-1"}
        ],
        write <- [:child_insert, :child_update] do
      ruled = &rule(&1, field, op)

      assert {write, field, {:ok, _result}} =
               {write, field, write(db, write, field, allowed, ruled)}

      if refused do
        assert {:error, %{code: :data_rule_failed}} = write(db, write, field, refused, ruled)
      end
    end
  end

  defp code(%{code: code}), do: code
  defp code(%{type: type}), do: type

  defp untouched(write) when write in [:update, :upsert_old, :child_update], do: [[nil]]
  defp untouched(_write), do: []

  defp stored(db, write, field) do
    table = if write in [:child_insert, :child_update], do: "slots", else: "visits"
    sql(db, "SELECT #{field} FROM #{table} WHERE id = 7")
  end

  # The same number may have more zeros.
  defp same?([[%Decimal{} = left]], %Decimal{} = right), do: Decimal.equal?(left, right)
  defp same?([[left]], right), do: left == right

  defp write(db, write, field, value, change \\ & &1) do
    sql(db, "DELETE FROM slots")
    sql(db, "DELETE FROM visits")
    sql(db, "INSERT INTO visits (id, tenant_id) VALUES (1, 'acme')")

    if write in [:update, :upsert_old],
      do: sql(db, "INSERT INTO visits (id, tenant_id, code) VALUES (7, 'acme', 'c')")

    if write == :child_update,
      do: sql(db, "INSERT INTO slots (id, parent_id, tenant_id) VALUES (7, 1, 'acme')")

    engine =
      change
      |> domain()
      |> Selecto.configure!(db, adapter: Adapter)
      |> Selecto.with_tenant("acme")

    row = %{"id" => 7, "tenant_id" => "acme", "code" => "c", to_string(field) => value}

    engine
    |> Selecto.write()
    |> operation(write, row, engine)
    |> SelectoUpdato.execute(engine)
  end

  defp operation(write, :insert, row, _engine), do: SelectoUpdato.insert(write, row)

  defp operation(write, :guarded_insert, row, engine) do
    write
    |> SelectoUpdato.insert(row)
    |> SelectoUpdato.enforce_query(Selecto.filter(engine, {"id", 7}))
  end

  defp operation(write, :update, row, _engine) do
    write
    |> SelectoUpdato.update(Map.drop(row, ["id", "tenant_id", "code"]))
    |> SelectoUpdato.filter({"id", 7})
  end

  defp operation(write, kind, row, _engine) when kind in [:upsert_new, :upsert_old],
    do: write |> SelectoUpdato.upsert(row) |> SelectoUpdato.conflict_target(["tenant_id", "code"])

  defp operation(write, kind, row, _engine) do
    slots =
      if kind == :child_insert,
        do: %{"mode" => "delta", "create" => [row]},
        else: %{"mode" => "delta", "update" => [Map.drop(row, ["tenant_id", "code"])]}

    write
    |> SelectoUpdato.update(%{"slots" => slots, "note" => "seen"})
    |> SelectoUpdato.filter({"id", 1})
  end

  defp rule(domain, field, op) do
    bound = if op == "number.gt", do: %{bound: "0"}, else: %{}

    domain
    |> without(@unruled)
    |> Map.put(:rules, %{
      schema: "selecto.data_rules.v1",
      definitions: %{valid: %{version: 1, test: Map.put(bound, :op, op)}},
      normalizers: %{},
      bindings: %{
        valid: %{
          subject: %{scope: :candidate, path: [field]},
          operations: [:insert, :update],
          rule: %{id: :valid, version: 1}
        }
      }
    })
  end

  defp without(domain, fields) do
    domain
    |> update_in([:source, :fields], &(&1 -- fields))
    |> update_in([:source, :columns], &Map.drop(&1, fields))
    |> update_in([:writes, :fields], &Map.drop(&1, fields))
  end

  defp domain(change) do
    slots = %{
      writable: true,
      cardinality: :many,
      ownership: :owned,
      allowed_ops: [:insert, :update, :delete],
      domain: "slots" |> domain(%{parent_id: %{type: :integer}}, %{}) |> change.(),
      child_key: :parent_id,
      parent_key: :id,
      strategy: :sync,
      identity_fields: [:id],
      delete_missing: true,
      write: %{modes: [:delta], create: true, update: true, delete: true}
    }

    domain("visits", %{}, %{slots: slots})
  end

  defp domain(table, more, relationships) do
    columns =
      Map.merge(more, %{
        id: %{type: :integer},
        tenant_id: %{type: :string},
        note: %{type: :string},
        code: %{type: :string},
        starts: %{type: :time},
        day: %{type: :date},
        amount: %{type: :decimal},
        size: %{type: :integer},
        active: %{type: :boolean},
        ratio: %{type: :float},
        doc: %{type: :jsonb},
        sizes: %{type: {:array, :integer}},
        tags: %{type: {:array, :string}}
      })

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
          insert: %{enabled: true},
          update: %{enabled: true},
          delete: %{enabled: true},
          upsert: %{enabled: true, conflict_targets: [["tenant_id", "code"]]}
        },
        fields:
          Map.new(columns, fn {name, _column} ->
            {name,
             %{insertable: true, updatable: name not in [:id, :tenant_id, :parent_id, :code]}}
          end),
        relationships: relationships
      }
    }
  end

  defp sql(db, statement) do
    {:ok, %{rows: rows}} = Adapter.execute(db, statement, [], [])
    rows
  end
end
