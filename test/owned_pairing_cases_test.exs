Code.require_file("test/support/owned_pairing_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.OwnedPairingCasesTest do
  use ExUnit.Case, async: true

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.OwnedPairingCases

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup do
    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.merge(pool_size: 1, parameters: [search_path: "pg_temp"])
      |> Adapter.connect()

    %{db: %{adapter: Adapter, connection: connection}}
  end
end
