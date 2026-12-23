defmodule Mix.Tasks.Selecto.BenchTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO

  test "every scenario runs" do
    output =
      capture_io(fn ->
        Mix.Tasks.Selecto.Bench.run(~w(--time 0 --warmup 0 --memory-time 0 --validate))
      end)

    assert output =~ "Running Selecto/Ecto benchmark"
  end

  test "an unknown scenario is refused" do
    assert_raise Mix.Error, ~r/unknown scenario/, fn ->
      Mix.Tasks.Selecto.Bench.run(~w(--scenario other))
    end
  end
end
