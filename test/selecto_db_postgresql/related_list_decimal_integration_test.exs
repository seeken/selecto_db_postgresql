defmodule SelectoDBPostgreSQL.RelatedListDecimalIntegrationTest do
  @moduledoc "A decimal in a related list keeps its digits, however the field is named."
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  setup do
    {:ok, db} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    parents = "selecto_list_decimal_#{System.unique_integer([:positive])}"

    for statement <- [
          "CREATE TABLE #{parents} (id int PRIMARY KEY)",
          "CREATE TABLE #{parents}_lines (id int PRIMARY KEY, parent_id int, price numeric)",
          "INSERT INTO #{parents} VALUES (1)",
          "INSERT INTO #{parents}_lines VALUES (1, 1, 12345678901234567.8900)"
        ],
        do: {:ok, _} = Adapter.execute(db, statement, [], [])

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP TABLE #{parents}, #{parents}_lines", [], [])
    end)

    %{db: db, parents: parents}
  end

  for keys <- [:atom, :string], name <- [:atom, :string] do
    test "columns keyed by #{keys}, a field named by #{name}", %{db: db, parents: parents} do
      field = if unquote(name) == :atom, do: :price, else: "price"

      query =
        parents
        |> domain(unquote(keys))
        |> Selecto.configure!(db, adapter: Adapter)
        |> Selecto.select(["id"])
        |> Selecto.subselect([
          %{fields: [:id, field], target_schema: :lines, format: :json_agg, alias: "lines"}
        ])

      assert {:ok, {[[1, lines]], _columns, _aliases}} = Selecto.execute(query)
      lines = if is_binary(lines), do: Jason.decode!(lines), else: lines
      assert lines == [%{"id" => 1, "price" => "12345678901234567.8900"}]
    end
  end

  test "a list of one decimal field", %{db: db, parents: parents} do
    query = fn config ->
      parents
      |> domain(:atom)
      |> Selecto.configure!(db, adapter: Adapter)
      |> Selecto.select(["id"])
      |> Selecto.subselect([Map.merge(%{fields: [:price], target_schema: :lines}, config)])
    end

    assert {:ok, {[[1, lines]], _columns, _aliases}} =
             Selecto.execute(query.(%{format: :json_agg, alias: "lines"}))

    lines = if is_binary(lines), do: Jason.decode!(lines), else: lines
    assert lines == ["12345678901234567.8900"]

    assert {:ok, {[[1, lines]], _columns, _aliases}} =
             Selecto.execute(query.(%{format: :array_agg, alias: "lines"}))

    assert lines == [Decimal.new("12345678901234567.8900")]
  end

  defp domain(parents, keys) do
    key = fn name -> if keys == :atom, do: name, else: Atom.to_string(name) end
    line_fields = [:id, :parent_id, :price]

    %{
      name: "Parents",
      source: %{
        source_table: parents,
        primary_key: :id,
        fields: [:id],
        redact_fields: [],
        columns: %{id: %{type: :integer}},
        associations: %{
          lines: %{queryable: :lines, field: :lines, owner_key: :id, related_key: :parent_id}
        }
      },
      schemas: %{
        lines: %{
          source_table: parents <> "_lines",
          primary_key: :id,
          fields: Enum.map(line_fields, key),
          redact_fields: [],
          columns: %{
            key.(:id) => %{type: :integer},
            key.(:parent_id) => %{type: :integer},
            key.(:price) => %{type: :decimal}
          },
          associations: %{}
        }
      },
      joins: %{lines: %{name: "Lines", type: :left}}
    }
  end
end
