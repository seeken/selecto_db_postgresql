Code.require_file("test/support/table_filter_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.TableFilterCasesTest do
  # Tables that state filters of their own, on PostgreSQL.
  use ExUnit.Case, async: false

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.TableFilterCases

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup_all do
    schema = "selecto_table_filters_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    {:ok, _} = Adapter.execute(admin, "CREATE SCHEMA #{schema}", [], [])

    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.merge(pool_size: 2, parameters: [search_path: schema])
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP SCHEMA #{schema} CASCADE", [], [])
    end)

    db = %{adapter: Adapter, connection: connection}
    FilterCases.fill(db)
    %{db: db}
  end

  # A hidden row ends the walk: Bob and Cyd are below Ann, who has left.
  test "a hierarchy walks the shown rows alone", %{db: db} do
    # A document in JSON cannot declare this join.
    join = %{
      type: :hierarchical,
      hierarchy_type: :adjacency_list,
      id_field: "id",
      parent_field: "manager_id"
    }

    document =
      FilterCases.changed(FilterCases.document("people"), [
        [["source", "required_filters"], []]
      ])

    for document <- [document, FilterCases.copied(document)] do
      {:ok, domain} = FilterCases.load(document)

      rows =
        FilterCases.rows(fn ->
          domain
          |> put_in([:joins, "active_manager"], join)
          |> Selecto.configure!(db.connection, adapter: db.adapter)
          |> Selecto.select(["id", "active_manager.name"])
        end)

      assert rows == [[1, nil], [2, nil], [3, nil], [4, nil], [5, nil], [6, "Eve"]]
    end
  end
end
