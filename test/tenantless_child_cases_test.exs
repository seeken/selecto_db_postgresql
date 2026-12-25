Code.require_file("test/support/tenantless_child_cases.exs", Mix.Project.deps_paths()[:selecto])

defmodule SelectoDBPostgreSQL.TenantlessChildCasesTest do
  use ExUnit.Case, async: true

  # Before the cases, which define the tests that it marks.
  @moduletag :postgres
  use SelectoTest.TenantlessChildCases

  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  setup do
    {:ok, connection} =
      ConnectionOptions.options()
      |> Keyword.merge(pool_size: 1, parameters: [search_path: "pg_temp"])
      |> Adapter.connect()

    db = %{adapter: Adapter, connection: connection}
    Cases.create_tables(db)
    %{db: db}
  end
end
