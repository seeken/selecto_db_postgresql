defmodule SelectoDBPostgreSQL.GeneratedNamesIntegrationTest do
  @moduledoc """
  Generated SQL writes a plain lower-case name bare and quotes every other
  name: keywords, mixed case, spaces, quotes, non-ASCII, a leading digit and a
  trailing newline all still read and write the column they name.
  """
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  # Names the read builder accepts, and names it refuses before any SQL, as
  # it did before names were written bare.
  @readable ~w(user desc current_date value name MixedCase 1st plain_col Order) ++ ["with space"]
  @unreadable ["quo\"te", "näme", "nl\n"]
  @columns @readable ++ @unreadable

  setup do
    {:ok, connection} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    Process.unlink(connection)
    on_exit(fn -> if Process.alive?(connection), do: GenServer.stop(connection) end)
    %{connection: connection}
  end

  defp quoted(name), do: ~s(") <> String.replace(name, ~s("), ~s("")) <> ~s(")

  defp domain(table, columns) do
    atoms = Enum.map(columns, &String.to_atom/1)

    %{
      name: "Generated names",
      source: %{
        source_table: table,
        source_schema: "pg_temp",
        primary_key: :id,
        fields: [:id | atoms],
        redact_fields: [],
        columns: Map.new([{:id, %{type: :integer}} | Enum.map(atoms, &{&1, %{type: :string}})]),
        associations: %{}
      },
      schemas: %{},
      joins: %{},
      writes: %{
        operations: %{insert: %{enabled: true}, update: %{enabled: true}},
        fields:
          Map.new([
            {:id, %{insertable: true}}
            | Enum.map(atoms, &{&1, %{insertable: true, updatable: true}})
          ])
      }
    }
  end

  defp create!(connection, table, columns) do
    Postgrex.query!(
      connection,
      "CREATE TEMP TABLE #{quoted(table)} (id integer PRIMARY KEY" <>
        Enum.map_join(columns, "", &(", " <> quoted(&1) <> " text")) <> ")",
      []
    )
  end

  test "odd column names read and write the columns they name", %{connection: connection} do
    create!(connection, "generated_names", @columns)
    domain = domain("generated_names", @columns)
    engine = Selecto.configure!(domain, connection, adapter: Adapter)

    insert = Map.new(@columns, &{String.to_atom(&1), "a " <> &1}) |> Map.put(:id, 1)

    assert {:ok, %{affected_rows: 1}} =
             domain
             |> SelectoUpdato.new()
             |> SelectoUpdato.insert(insert)
             |> SelectoUpdato.execute(engine)

    for column <- @columns do
      assert {:ok, %{affected_rows: 1}} =
               domain
               |> SelectoUpdato.new()
               |> SelectoUpdato.filter({:id, 1})
               |> SelectoUpdato.update(%{String.to_atom(column) => "b " <> column})
               |> SelectoUpdato.execute(engine),
             inspect(column)
    end

    [row] = Postgrex.query!(connection, "SELECT * FROM generated_names", []).rows
    assert row == [1 | Enum.map(@columns, &("b " <> &1))]

    for column <- @readable do
      query =
        engine
        |> Selecto.select(["id", column])
        |> Selecto.filter([{column, "b " <> column}])
        |> Selecto.order_by([column])

      assert {:ok, {[[1, "b " <> ^column]], ["id", ^column], _}} = Selecto.execute(query),
             inspect(column)
    end

    for column <- @unreadable do
      assert_raise RuntimeError, ~r/Invalid Table\/Column\/Alias Name/, fn ->
        engine |> Selecto.select(["id", column]) |> Selecto.execute()
      end
    end
  end

  test "names stay bare only when PostgreSQL reads them as written", %{connection: connection} do
    create!(connection, "generated_names", ["plain_col", "user", "MixedCase"])

    engine =
      Selecto.configure!(
        domain("generated_names", ["plain_col", "user", "MixedCase"]),
        connection,
        adapter: Adapter
      )

    {sql, _params} =
      engine
      |> Selecto.select(["id", "plain_col", "user", "MixedCase"])
      |> Selecto.filter([{"plain_col", "x"}])
      |> Selecto.to_sql()

    assert sql =~
             ~s|selecto_root.id, selecto_root.plain_col, selecto_root."user", selecto_root."MixedCase"|

    assert sql =~ ~s|from generated_names selecto_root|
    assert sql =~ ~s|selecto_root.plain_col = $1|
  end

  # On earlier releases a table named with a keyword missing from the old
  # list was written bare: these failed with a syntax error, and
  # current_user read the function of that name instead of the table.
  test "a table named with a keyword reads its own rows", %{connection: connection} do
    for table <- ["desc", "analyse", "window", "current_user", "lateral"] do
      create!(connection, table, ["label"])

      Postgrex.query!(
        connection,
        "INSERT INTO #{quoted(table)} VALUES (7, #{"'" <> table <> "'"})",
        []
      )

      query =
        domain(table, ["label"])
        |> Selecto.configure!(connection, adapter: Adapter)
        |> Selecto.select(["id", "label"])
        |> Selecto.filter([{"id", 7}])

      assert {:ok, {[[7, ^table]], _, _}} = Selecto.execute(query), table
      assert elem(Selecto.to_sql(query), 0) =~ ~s|from #{quoted(table)} selecto_root|
    end
  end

  # On earlier releases a join named with one of these keywords was written
  # bare as its alias, a syntax error on PostgreSQL.
  test "a join named with a keyword reads its rows", %{connection: connection} do
    create!(connection, "join_owner", ["label"])
    create!(connection, "join_target", ["label"])
    Postgrex.query!(connection, "ALTER TABLE join_owner ADD COLUMN target_id integer", [])
    Postgrex.query!(connection, "INSERT INTO join_target VALUES (5, 'target')", [])
    Postgrex.query!(connection, "INSERT INTO join_owner VALUES (1, 'owner', 5)", [])

    for name <- ["desc", "window", "analyse", "current_user", "lateral"] do
      field = String.to_atom(name)
      target = domain("join_target", ["label"]).source

      domain =
        domain("join_owner", ["label", "target_id"])
        |> put_in([:source, :associations], %{
          field => %{
            queryable: :targets,
            field: field,
            owner_key: :target_id,
            related_key: :id,
            cardinality: :one
          }
        })
        |> Map.put(:schemas, %{targets: target})
        |> Map.put(:joins, %{field => %{type: :left, name: name}})

      query =
        domain
        |> Selecto.configure!(connection, adapter: Adapter)
        |> Selecto.select(["id", name <> ".label"])

      assert {:ok, {[[1, "target"]], _, _}} = Selecto.execute(query), name
      assert elem(Selecto.to_sql(query), 0) =~ ~s|left join join_target #{quoted(name)} on|
    end
  end

  test "every PostgreSQL keyword is written quoted", %{connection: connection} do
    keywords = Postgrex.query!(connection, "SELECT word FROM pg_get_keywords()", []).rows

    missing = for [word] <- keywords, Selecto.SqlName.bare?(word), do: word
    assert missing == []

    assert MapSet.subset?(
             MapSet.new(List.flatten(keywords)),
             MapSet.new(Selecto.SqlName.keywords())
           )
  end
end
