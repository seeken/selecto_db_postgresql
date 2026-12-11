defmodule SelectoDBPostgreSQL.UniqueKeyColumnsTest do
  @moduledoc """
  The columns of a violated unique key in a classified write error: read from
  the start of the server's DETAIL, never from the conflicting values. Also
  the relation the server names (schema and table) and whether the statement
  itself raised the error.
  """

  use ExUnit.Case, async: false

  alias Selecto.Write.{Command, Error}
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  describe "unique_key_columns/1" do
    test "reads bare and quoted names in key order" do
      assert Adapter.unique_key_columns("Key (sku)=(A) already exists.") == ["sku"]

      assert Adapter.unique_key_columns("Key (tenant_id, sku)=(7, A) already exists.") ==
               ["tenant_id", "sku"]

      assert Adapter.unique_key_columns(~s|Key ("MixedCase", _a1)=(x, 1) already exists.|) ==
               ["MixedCase", "_a1"]

      # A doubled quote is one quote; a quoted name may hold any text.
      assert Adapter.unique_key_columns(~s|Key ("a"", ""b", "c)=(d")=(1, 2) already exists.|) ==
               [~s|a", "b|, "c)=(d"]

      assert Adapter.unique_key_columns(~s|Key ("größe")=(1) already exists.|) == ["größe"]
    end

    test "nothing in the values changes the columns" do
      for value <- [
            "Key (other)=(1) already exists.",
            ")=(",
            "x)=(y), other)=(",
            ~s|", "other|,
            "a, b",
            "'quoted', \"double\"",
            ""
          ] do
        assert Adapter.unique_key_columns("Key (sku)=(#{value}) already exists.") == ["sku"]

        assert Adapter.unique_key_columns("Key (tenant_id, sku)=(7, #{value}) already exists.") ==
                 ["tenant_id", "sku"]
      end
    end

    test "anything that is not a plain column list yields no columns" do
      for detail <- [
            nil,
            "",
            :detail,
            "Key (lower(name))=(a) already exists.",
            "Key (tenant_id, lower(name))=(7, a) already exists.",
            "Key (coalesce(a, b), c)=(1, 2) already exists.",
            "Key ((a + b))=(3) already exists.",
            "Key ((name::text))=(a) already exists.",
            ~s|Key ("MyFunc"(a))=(1) already exists.|,
            # Not at the start of the text.
            " Key (sku)=(A) already exists.",
            "DETAIL: Key (sku)=(A) already exists.",
            "Schlüssel »(sku)=(A)« existiert bereits.",
            # Names the server would have quoted, and broken lists.
            "Key (Sku)=(A) already exists.",
            "Key (1a)=(A) already exists.",
            "Key (a$b)=(A) already exists.",
            "Key (a,b)=(1, 2) already exists.",
            "Key (a, )=(1) already exists.",
            "Key ()=() already exists.",
            "Key (sku) already exists.",
            "Key (sku",
            ~s|Key ("sku)=(A) already exists.|,
            ~s|Key ("")=(A) already exists.|
          ] do
        assert Adapter.unique_key_columns(detail) == nil, inspect(detail)
      end
    end
  end

  describe "a real unique violation" do
    @describetag :postgres

    setup do
      {:ok, connection} = Adapter.connect(Keyword.put(ConnectionOptions.options(), :pool_size, 1))
      Process.unlink(connection)
      on_exit(fn -> if Process.alive?(connection), do: GenServer.stop(connection) end)

      Postgrex.query!(connection, "CREATE TEMP TABLE ukc_tools (id integer PRIMARY KEY)", [])

      Postgrex.query!(
        connection,
        "CREATE TEMP TABLE ukc_audit (sku text UNIQUE, name text NOT NULL)",
        []
      )

      Postgrex.query!(connection, "INSERT INTO ukc_audit VALUES ('taken', 'x')", [])

      Postgrex.query!(
        connection,
        """
        CREATE TEMP TABLE ukc_items (
          id integer PRIMARY KEY,
          tenant_id integer NOT NULL,
          sku text NOT NULL,
          "MixedCase" text,
          "order" text,
          name text NOT NULL,
          note text,
          tool_id integer REFERENCES ukc_tools (id),
          CONSTRAINT ukc_items_tenant_sku UNIQUE (tenant_id, sku),
          CONSTRAINT ukc_items_mixed UNIQUE ("MixedCase"),
          CONSTRAINT ukc_items_keyword UNIQUE ("order", note),
          CONSTRAINT ukc_items_named CHECK (name <> '')
        )
        """,
        []
      )

      Postgrex.query!(
        connection,
        "CREATE UNIQUE INDEX ukc_items_lower ON ukc_items (lower(name))"
      )

      Postgrex.query!(
        connection,
        "INSERT INTO ukc_items VALUES (1, 7, 'A', 'M', 'o', 'first', 'n', NULL)"
      )

      %{connection: connection}
    end

    defp insert(connection, values) do
      row = Map.merge(%{"id" => 2, "tenant_id" => 8, "sku" => "B", "name" => "second"}, values)

      {:ok, command} =
        Command.new(%{
          operation: :insert,
          relation: "pg_temp.ukc_items",
          assignments: for({field, value} <- row, do: %{field: field, value: {:literal, value}})
        })

      result = Adapter.execute_write_unsafe(connection, command)
      assert [[1]] == Postgrex.query!(connection, "SELECT count(*) FROM ukc_items", []).rows
      result
    end

    defp unique(connection, values) do
      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, values)

      assert details.category == :unique_violation
      assert details.table == "ukc_items"
      # A temporary table's schema, as the server names it.
      assert details.schema =~ ~r/\Apg_temp_[0-9]+\z/
      assert details.direct? == true
      assert details.column == nil
      details
    end

    test "names the key's columns: single, composite, quoted mixed case and keyword", %{
      connection: connection
    } do
      assert %{constraint: "ukc_items_pkey", columns: ["id"]} = unique(connection, %{"id" => 1})

      assert %{constraint: "ukc_items_tenant_sku", columns: ["tenant_id", "sku"]} =
               unique(connection, %{"tenant_id" => 7, "sku" => "A"})

      assert %{constraint: "ukc_items_mixed", columns: ["MixedCase"]} =
               unique(connection, %{"MixedCase" => "M"})

      assert %{constraint: "ukc_items_keyword", columns: ["order", "note"]} =
               unique(connection, %{"order" => "o", "note" => "n"})
    end

    test "a conflicting value cannot change the columns reported", %{connection: connection} do
      for value <- [
            "Key (other)=(1) already exists.",
            "x)=(y",
            "7, A)=(tenant_id, note",
            ~s|a, "b", 'c'|,
            ~s|", "other|
          ] do
        Postgrex.query!(
          connection,
          ~s|INSERT INTO ukc_items (id, tenant_id, sku, "MixedCase", name) VALUES ($1, 9, $2, $2, $2)|,
          [100 + :erlang.phash2(value, 1000), value]
        )

        assert {:error, %Error{details: details}} =
                 Adapter.execute_write_unsafe(
                   connection,
                   elem(
                     Command.new(%{
                       operation: :insert,
                       relation: "pg_temp.ukc_items",
                       assignments: [
                         %{field: "id", value: {:literal, 3}},
                         %{field: "tenant_id", value: {:literal, 9}},
                         %{field: "sku", value: {:literal, value}},
                         %{field: "name", value: {:literal, "third"}}
                       ]
                     }),
                     1
                   )
                 )

        assert details.category == :unique_violation
        assert details.constraint == "ukc_items_tenant_sku"
        assert details.columns == ["tenant_id", "sku"]

        assert {:error, %Error{details: details}} =
                 Adapter.execute_write_unsafe(
                   connection,
                   elem(
                     Command.new(%{
                       operation: :insert,
                       relation: "pg_temp.ukc_items",
                       assignments: [
                         %{field: "id", value: {:literal, 3}},
                         %{field: "tenant_id", value: {:literal, 10}},
                         %{field: "sku", value: {:literal, "C"}},
                         %{field: "MixedCase", value: {:literal, value}},
                         %{field: "name", value: {:literal, "third"}}
                       ]
                     }),
                     1
                   )
                 )

        assert details.constraint == "ukc_items_mixed"
        assert details.columns == ["MixedCase"]
        refute inspect(details) =~ value
      end
    end

    test "an expression key reports no columns", %{connection: connection} do
      assert %{constraint: "ukc_items_lower", columns: nil} =
               unique(connection, %{"name" => "FIRST"})
    end

    test "other constraint classes keep their members and report no key columns", %{
      connection: connection
    } do
      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, %{"name" => nil})

      assert %{
               category: :not_null_violation,
               table: "ukc_items",
               column: "name",
               columns: nil,
               constraint: nil,
               direct?: true
             } = details

      assert details.schema =~ ~r/\Apg_temp_[0-9]+\z/

      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, %{"name" => ""})

      assert %{
               category: :check_violation,
               table: "ukc_items",
               column: nil,
               columns: nil,
               constraint: "ukc_items_named",
               direct?: true
             } = details

      # The server's DETAIL here is `Key (tool_id)=(99) is not present in
      # table "ukc_tools".`: a key list, but not of a violated unique key.
      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, %{"tool_id" => 99})

      assert %{
               category: :foreign_key_violation,
               table: "ukc_items",
               column: nil,
               columns: nil,
               constraint: "ukc_items_tool_id_fkey"
             } = details
    end

    # PostgreSQL 18 reports the refusal of a RESTRICT foreign key as 23001;
    # 17 and older report it as 23503, as every version reports NO ACTION.
    test "a delete or key update a foreign key refuses is a foreign-key violation, " <>
           "RESTRICT included",
         %{connection: connection} do
      for statement <- [
            "CREATE TEMP TABLE ukc_pins (id integer PRIMARY KEY, tool_id integer NOT NULL " <>
              "REFERENCES ukc_tools (id) ON DELETE RESTRICT ON UPDATE RESTRICT)",
            "INSERT INTO ukc_tools VALUES (1), (2)",
            "INSERT INTO ukc_pins VALUES (1, 1)",
            # NO ACTION, the default.
            "UPDATE ukc_items SET tool_id = 2 WHERE id = 1"
          ],
          do: Postgrex.query!(connection, statement, [])

      %{rows: [[version]]} = Postgrex.query!(connection, "SHOW server_version_num", [])
      restrict = if String.to_integer(version) >= 180_000, do: "23001", else: "23503"

      # What the server itself says: the table is the referencing one.
      for {id, sqlstate, table} <- [{1, restrict, "ukc_pins"}, {2, "23503", "ukc_items"}] do
        assert {:error, %Postgrex.Error{postgres: %{pg_code: ^sqlstate, table: ^table}}} =
                 Postgrex.query(connection, "DELETE FROM ukc_tools WHERE id = $1", [id])
      end

      write = fn operation, id ->
        {:ok, command} =
          Command.new(%{
            operation: operation,
            relation: "pg_temp.ukc_tools",
            assignments:
              if(operation == :update, do: [%{field: "id", value: {:literal, id + 10}}], else: []),
            predicate: {:eq, {:field, "id"}, {:literal, id}}
          })

        Adapter.execute_write_unsafe(connection, command)
      end

      for operation <- [:delete, :update],
          {id, table} <- [{1, "ukc_pins"}, {2, "ukc_items"}] do
        assert {:error, %Error{type: :native_constraint_violation, details: details}} =
                 write.(operation, id),
               inspect({operation, id})

        assert %{
                 category: :foreign_key_violation,
                 table: ^table,
                 column: nil,
                 columns: nil,
                 recoverable?: true
               } = details

        assert details.constraint == table <> "_tool_id_fkey"
        assert details.schema =~ ~r/\Apg_temp_[0-9]+\z/
      end

      assert [[1], [2]] ==
               Postgrex.query!(connection, "SELECT id FROM ukc_tools ORDER BY id", []).rows

      # The same writes go through once nothing references the rows.
      Postgrex.query!(connection, "DELETE FROM ukc_pins", [])
      Postgrex.query!(connection, "UPDATE ukc_items SET tool_id = NULL", [])
      assert {:ok, %{affected_rows: 1}} = write.(:update, 1)
      assert {:ok, %{affected_rows: 1}} = write.(:delete, 2)
    end

    test "a violation raised inside a trigger is not the statement's own", %{
      connection: connection
    } do
      Postgrex.query!(
        connection,
        """
        CREATE FUNCTION pg_temp.ukc_items_audit() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.note = 'audit-unique' THEN
            INSERT INTO ukc_audit VALUES ('taken', 'y');
          ELSIF NEW.note = 'audit-null' THEN
            INSERT INTO ukc_audit VALUES ('fresh', NULL);
          ELSIF NEW.note = 'raise' THEN
            RAISE EXCEPTION 'imitation' USING
              ERRCODE = 'unique_violation',
              DETAIL = 'Key (' || NEW.sku || ')=(x) already exists.',
              TABLE = 'ukc_items',
              SCHEMA = 'public';
          END IF;
          RETURN NEW;
        END $$
        """,
        []
      )

      Postgrex.query!(
        connection,
        "CREATE TRIGGER ukc_items_audit BEFORE INSERT ON ukc_items " <>
          "FOR EACH ROW EXECUTE FUNCTION pg_temp.ukc_items_audit()",
        []
      )

      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, %{"note" => "audit-unique"})

      assert %{
               category: :unique_violation,
               table: "ukc_audit",
               columns: ["sku"],
               direct?: false
             } = details

      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, %{"note" => "audit-null"})

      assert %{
               category: :not_null_violation,
               table: "ukc_audit",
               column: "name",
               direct?: false
             } = details

      # A trigger can raise the SQLSTATE with a DETAIL of its own making, and
      # name any relation: the adapter reports what the server sent, marked
      # as not the statement's own.
      assert {:error, %Error{type: :native_constraint_violation, details: details}} =
               insert(connection, %{"note" => "raise", "sku" => "name, note"})

      assert %{
               category: :unique_violation,
               table: "ukc_items",
               schema: "public",
               columns: ["name", "note"],
               direct?: false
             } = details

      refute Map.has_key?(details, :where)
      refute inspect(details) =~ "PL/pgSQL"
    end
  end
end
