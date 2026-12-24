Code.require_file("test/support/or_on_top_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.OrOnTopTest do
  # A condition with an OR on top lifts no limit, on PostgreSQL.
  use ExUnit.Case, async: false

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.OrOnTopCases

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup_all do
    schema = "selecto_or_on_top_#{System.unique_integer([:positive])}"
    {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
    {:ok, _} = Adapter.execute(admin, "CREATE SCHEMA #{schema}", [], [])

    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.merge(pool_size: 1, parameters: [search_path: schema])
      |> Adapter.connect()

    on_exit(fn ->
      {:ok, admin} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      {:ok, _} = Adapter.execute(admin, "DROP SCHEMA #{schema} CASCADE", [], [])
    end)

    %{db: %{adapter: Adapter, connection: connection}}
  end
end
