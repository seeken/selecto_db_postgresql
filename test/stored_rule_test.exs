Code.require_file("test/support/stored_rule_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.StoredRuleTest do
  # A data rule holds for the row as it is stored, on PostgreSQL.
  use ExUnit.Case, async: false

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.StoredRuleCases, reads: true

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup_all do
    schema = "selecto_stored_rule_#{System.unique_integer([:positive])}"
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
