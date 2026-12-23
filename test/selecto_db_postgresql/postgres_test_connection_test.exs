defmodule SelectoDBPostgreSQL.Verification.ConnectionOptionsTest do
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  test "parses PostgreSQL URLs into current Postgrex options" do
    options =
      ConnectionOptions.from_url!(
        "postgresql://test%40user:p%3Ass@db.example.test:55432/selecto%5Ftest?sslmode=require"
      )

    assert options[:hostname] == "db.example.test"
    assert options[:port] == 55_432
    assert options[:username] == "test@user"
    assert options[:password] == "p:ss"
    assert options[:database] == "selecto_test"
    assert options[:ssl]
    refute Keyword.has_key?(options, :url)
  end

  test "accepts a nonempty username without a password" do
    options = ConnectionOptions.from_url!("postgres://test%40user@db.example.test/selecto")

    assert options[:username] == "test@user"
    assert options[:password] == nil

    empty_password =
      ConnectionOptions.from_url!("postgres://test%40user:@db.example.test/selecto")

    assert empty_password[:password] == ""
  end

  test "preserves explicit TLS disable and rejects unsupported or ambiguous SSL modes" do
    assert ConnectionOptions.from_url!(
             "postgres://user:password@example.test/database?sslmode=disable"
           )[:ssl] == false

    for query <- ["sslmode=prefer", "sslmode=require&sslmode=disable", "application_name=test"] do
      assert_invalid_url("postgres://user:password@example.test/database?#{query}")
    end
  end

  test "rejects malformed scheme, credentials, database, fragments, and ports" do
    for url <- [
          "https://user:password@example.test/database",
          "postgres://example.test/database",
          "postgres://:password@example.test/database",
          "postgres://%ZZ:password@example.test/database",
          "postgres://user:%ZZ@example.test/database",
          "postgres://user:password@example.test",
          "postgres://user:password@example.test/database%2Fextra",
          "postgres://user:password@example.test/%ZZ",
          "postgres://user:password@example.test:0/database",
          "postgres://user:password@example.test:65536/database",
          "postgres://user:password@example.test:not-a-port/database",
          "postgres://user:password@example.test/database#fragment"
        ] do
      assert_invalid_url(url)
    end
  end

  @names ~w(SELECTO_POSTGRES_TEST_URL SELECTO_POSTGRES_TEST_HOST SELECTO_POSTGRES_TEST_PORT
    PGHOST PGPORT)

  describe "the environment" do
    setup do
      before = Map.new(@names, &{&1, System.get_env(&1)})
      on_exit(fn -> System.put_env(before) end)
      Enum.each(@names, &System.delete_env/1)
    end

    test "ports are validated before Postgrex receives them" do
      System.put_env("SELECTO_POSTGRES_TEST_HOST", "db.example.test")
      System.put_env("SELECTO_POSTGRES_TEST_PORT", "65536")

      assert_raise ArgumentError, ~r/integer from 1 to 65535/, fn ->
        ConnectionOptions.options()
      end
    end

    test "names the server: nothing stands in for a host or a port" do
      for named <- [
            %{},
            %{"SELECTO_POSTGRES_TEST_HOST" => "db.example.test"},
            %{"SELECTO_POSTGRES_TEST_PORT" => "55432"},
            %{"PGHOST" => "db.example.test"}
          ] do
        Enum.each(@names, &System.delete_env/1)
        System.put_env(named)

        assert_raise ArgumentError, ~r/no PostgreSQL server is named/, fn ->
          ConnectionOptions.options()
        end
      end

      System.put_env("PGPORT", "55432")
      assert ConnectionOptions.options()[:hostname] == "db.example.test"
      assert ConnectionOptions.options()[:port] == 55_432
    end
  end

  defp assert_invalid_url(url) do
    error = assert_raise ArgumentError, fn -> ConnectionOptions.from_url!(url) end

    assert error.message =~ "SELECTO_POSTGRES_TEST_URL"
    refute error.message =~ url
  end
end
