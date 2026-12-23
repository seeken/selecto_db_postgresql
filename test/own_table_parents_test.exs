Code.require_file("test/support/own_table_parents.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.OwnTableParentsTest do
  use ExUnit.Case, async: true

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.OwnTableParents

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup do
    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.merge(pool_size: 1, parameters: [search_path: "pg_temp"])
      |> Adapter.connect()

    db = %{adapter: Adapter, connection: connection}
    OwnTableParents.create_tables(db)
    %{db: db}
  end
end
