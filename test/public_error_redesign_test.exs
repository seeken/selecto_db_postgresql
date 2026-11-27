defmodule SelectoDBPostgreSQL.Adapter.PublicErrorRedesignTest do
  use ExUnit.Case, async: false

  alias SelectoDBPostgreSQL.Adapter, as: Adapter

  test "normalization exposes code independently of its error family" do
    refusal = %Selecto.Error{
      type: :validation_error,
      message: "trusted tenant scope is required",
      details: %{code: :missing_tenant_scope}
    }

    assert %Selecto.Error{code: :missing_tenant_scope, type: :validation_error} =
             normalized = Adapter.normalize_error(refusal)

    assert normalized.details == refusal.details
    assert Adapter.normalize_error(normalized) == normalized
  end

  test "external unknown codes remain strings without interning atoms" do
    # Warm normalization before counting atoms created by unrelated module loading.
    Adapter.normalize_error(%Selecto.Error{type: :validation_error, details: %{}})

    codes =
      for index <- 1..100,
          do: "external_adapter_code_#{index}_#{System.unique_integer([:positive])}"

    Adapter.normalize_error(%Selecto.Error{
      type: :validation_error,
      details: %{code: "warm_external_code"}
    })

    for code <- codes do
      assert_raise ArgumentError, fn -> :erlang.binary_to_existing_atom(code, :utf8) end
    end

    before_count = :erlang.system_info(:atom_count)

    for code <- codes do
      error = %Selecto.Error{type: :validation_error, message: "refused", details: %{code: code}}
      assert %Selecto.Error{code: ^code} = Adapter.normalize_error(error)
    end

    after_count = :erlang.system_info(:atom_count)

    for code <- codes do
      assert_raise ArgumentError, fn -> :erlang.binary_to_existing_atom(code, :utf8) end
    end

    assert after_count == before_count
  end

  test "with_connection exit details exclude SQL and parameters" do
    assert {:error, %Selecto.Error{type: :connection_error} = error} =
             Adapter.with_connection(self(), fn _connection -> exit(unsafe_exit()) end)

    assert error.details == %{exit_reason: :timeout}
    assert_safe_exit(error)
  end

  test "transaction checkout exit details exclude SQL and parameters" do
    pool = checkout_exit_pool()

    assert {:error, %Selecto.Error{type: :connection_error} = error} =
             Adapter.transaction(pool, fn _connection -> flunk("callback must not run") end)

    assert_safe_exit(error)
  end

  test "pooled query checkout exit details exclude SQL and parameters" do
    pool = checkout_exit_pool()

    assert {:error, %Selecto.Error{type: :connection_error} = error} =
             Adapter.execute_pool(%{pool: pool}, "SELECT fixture", [], prepared: false)

    assert_safe_exit(error)
  end

  defp assert_safe_exit(error) do
    for value <- [error.details, Selecto.Error.to_map(error)] do
      rendered = inspect(value, limit: :infinity)
      refute rendered =~ "secret_column"
      refute rendered =~ "param-value"
    end
  end

  defp unsafe_exit do
    {:timeout,
     {GenServer, :call, [self(), {:query, "SELECT secret_column", ["param-value"]}, 5000]}}
  end

  defp checkout_exit_pool do
    pool =
      spawn(fn ->
        receive do
          {:db_connection, {caller, ref}, {:checkout, _callers, _time, _queue}} ->
            send(caller, {ref, {:exit, unsafe_exit()}})
        end
      end)

    on_exit(fn -> if Process.alive?(pool), do: Process.exit(pool, :kill) end)
    pool
  end
end
