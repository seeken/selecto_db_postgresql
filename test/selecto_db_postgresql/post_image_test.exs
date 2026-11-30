defmodule SelectoDBPostgreSQL.PostImageTest do
  use ExUnit.Case, async: true

  alias Selecto.Write.Command
  alias SelectoDBPostgreSQL.{PostImage, WriteCompiler}

  defmodule HostContext do
    defstruct [:tenant_id, selecto_bind_post_image_text: false]
  end

  test "trusted hosts retain untyped scope literals unless parameter binding is requested" do
    text = "quoted ' and \\ punctuation (SELECT 1)"
    command = command(text)
    statement = %{text: "UPDATE \"items\" SET \"name\" = $1", params: ["updated"]}
    compile = &WriteCompiler.compile_predicate(&1, [], &2)

    assert {:ok, default} = PostImage.returning(statement, command, compile)
    assert {:ok, ^default} = PostImage.returning(statement, command, compile, [])

    assert {:ok, ^default} =
             PostImage.returning(statement, command, compile,
               context: %{selecto_bind_post_image_text: false}
             )

    assert default.text ==
             statement.text <>
               " RETURNING CASE WHEN (\"scope\" = E'quoted '' and \\\\ punctuation (SELECT 1)') THEN tableoid ELSE NULL END AS selecto_post_image_key_0"

    assert default.params == ["updated"]

    assert {:ok, bound} =
             PostImage.returning(statement, command, compile,
               context: %{selecto_bind_post_image_text: true}
             )

    assert bound.text ==
             statement.text <>
               " RETURNING CASE WHEN (\"scope\" = $2) THEN tableoid ELSE NULL END AS selecto_post_image_key_0"

    assert bound.params == ["updated", text]
    refute bound.text =~ text
  end

  test "bound scope text stays data even when the default literal renderer cannot admit it" do
    text = "zero" <> <<0>> <> "byte"
    command = command(text)
    statement = %{text: "UPDATE \"items\" SET \"name\" = $1", params: ["updated"]}
    compile = &WriteCompiler.compile_predicate(&1, [], &2)

    assert {:error, %Selecto.Write.Error{type: :invalid_command}} =
             PostImage.returning(statement, command, compile)

    assert {:ok, %{params: ["updated", ^text], text: sql}} =
             PostImage.returning(statement, command, compile,
               context: %{selecto_bind_post_image_text: true}
             )

    refute sql =~ <<0>>
    assert sql =~ "\"scope\" = $2"
  end

  test "context structs and other values without the flag retain the default path" do
    command = command("scope text")
    statement = %{text: "UPDATE \"items\" SET \"name\" = $1", params: ["updated"]}
    compile = &WriteCompiler.compile_predicate(&1, [], &2)
    assert {:ok, default} = PostImage.returning(statement, command, compile)

    for context <- [%URI{}, %HostContext{tenant_id: 7}, %{}, nil, :host_context, []] do
      assert {:ok, ^default} =
               PostImage.returning(statement, command, compile, context: context)
    end

    assert {:ok, %{params: ["updated", "scope text"], text: sql}} =
             PostImage.returning(statement, command, compile,
               context: %HostContext{tenant_id: 7, selecto_bind_post_image_text: true}
             )

    assert sql =~ "\"scope\" = $2"
  end

  defp command(text) do
    scope = {:eq, {:field, "scope"}, {:literal, text}}

    {:ok, command} =
      Command.new(%{
        operation: :update,
        relation: "items",
        assignments: [%{field: "name", value: {:literal, "updated"}}],
        predicate: scope,
        metadata: %{post_image: %{predicate: scope, key: ["id"]}}
      })

    command
  end
end
