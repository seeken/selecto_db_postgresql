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
    before_count = :erlang.system_info(:atom_count)

    for index <- 1..100 do
      code = "external_adapter_code_#{index}_#{System.unique_integer([:positive])}"
      error = %Selecto.Error{type: :validation_error, message: "refused", details: %{code: code}}
      assert %Selecto.Error{code: ^code} = Adapter.normalize_error(error)
    end

    assert :erlang.system_info(:atom_count) == before_count
  end
end
