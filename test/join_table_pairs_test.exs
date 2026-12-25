Code.require_file("test/support/join_table_pairs.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.JoinTablePairsTest do
  # A join table that holds a pair twice, on PostgreSQL.
  use ExUnit.Case, async: false

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.JoinTablePairs

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup_all do
    schema = "selecto_join_pairs_#{System.unique_integer([:positive])}"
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
    Cases.create_tables(db)
    %{db: db}
  end
end
