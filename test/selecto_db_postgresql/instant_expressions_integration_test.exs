defmodule SelectoDBPostgreSQL.InstantExpressionsIntegrationTest do
  @moduledoc """
  Instants in expressions and comparisons: a column that holds UTC without a zone
  (`storage: :naive_utc`) beside one with a zone, datetimes with an offset, and
  readings without one, which are in the query's zone or else the session's.
  """
  use ExUnit.Case, async: false

  alias Selecto.Expr
  alias SelectoDBPostgreSQL.Adapter
  alias SelectoDBPostgreSQL.Verification.ConnectionOptions

  @moduletag :postgres

  @reading "2026-03-08 06:30:00"
  @instant ~U[2026-03-08 06:30:00Z]

  # {id, created_at, paid_at}; created_at is stored without a zone.
  @rows [
    {1, @instant, @instant},
    {2, nil, ~U[2026-03-08 13:30:00Z]},
    {3, ~U[2026-03-08 01:00:00Z], nil},
    {4, @instant, ~U[2026-03-07 21:30:00Z]},
    {5, ~U[2026-03-08 13:30:00Z], ~U[2026-03-08 01:00:00Z]}
  ]

  for session <- ["UTC", "America/Denver", "Asia/Tokyo"], zone <- [nil, "UTC", "Asia/Kolkata"] do
    describe "session in #{session}, query in #{zone || "no zone"}" do
      @describetag session: session, zone: zone

      setup %{session: session, zone: zone} do
        query = connect(session)
        query = if zone, do: Selecto.timezone(query, zone), else: query
        %{query: query, effective: zone || session}
      end

      test "columns with and without a zone are one kind of instant", %{query: query} do
        for {selector, expected} <- [
              {Expr.coalesce(["created_at", "paid_at"]), fn a, b -> a || b end},
              {Expr.coalesce(["paid_at", "created_at"]), fn a, b -> b || a end},
              {Expr.nullif("created_at", "paid_at"), fn a, b -> if a != b, do: a end},
              {Expr.case_when([{{"id", 2}, {:field, "paid_at"}}], {:field, "created_at"}),
               fn a, b -> a || if(b == ~U[2026-03-08 13:30:00Z], do: b) end},
              {Expr.cast("created_at", :utc_datetime), fn a, _b -> a end},
              {Expr.cast("paid_at", :utc_datetime), fn _a, b -> b end},
              {"first_at", fn a, b -> a || b end},
              {"changed_at", fn a, b -> if a != b, do: a end}
            ],
            do: assert({selector, values(query, selector)} == {selector, each_row(expected)})

        for {filter, expected} <- [
              {{"created_at", {:=, {:ref, "paid_at"}}}, [1]},
              {{"created_at", {:>, {:ref, "paid_at"}}}, [4, 5]},
              {{"paid_at", {:<, {:ref, "created_at"}}}, [4, 5]},
              {Expr.subquery_in("created_at", column(query, "paid_at")), [1, 3, 4, 5]},
              {Expr.subquery_in("paid_at", column(query, "created_at")), [1, 2, 5]},
              {Expr.compare_any(:lt, "created_at", column(query, "paid_at")), [1, 3, 4]}
            ],
            do: assert({filter, ids(query, filter)} == {filter, expected})
      end

      test "set operations combine instants", %{query: query} do
        created = column(query, "created_at")
        paid = column(query, "paid_at")

        for {combined, expected} <- [
              {Selecto.union(created, paid),
               [
                 ~U[2026-03-07 21:30:00Z],
                 ~U[2026-03-08 01:00:00Z],
                 @instant,
                 ~U[2026-03-08 13:30:00Z]
               ]},
              {Selecto.intersect(paid, created),
               [~U[2026-03-08 01:00:00Z], @instant, ~U[2026-03-08 13:30:00Z]]},
              {Selecto.except(paid, created), [~U[2026-03-07 21:30:00Z]]},
              {created |> Selecto.except(paid) |> Selecto.union(paid),
               [
                 ~U[2026-03-07 21:30:00Z],
                 ~U[2026-03-08 01:00:00Z],
                 @instant,
                 ~U[2026-03-08 13:30:00Z]
               ]}
            ],
            do:
              assert(
                combined |> rows() |> List.flatten() |> Enum.map(&utc/1) |> Enum.sort(DateTime) ==
                  expected
              )
      end

      test "a reading without a zone is in the effective zone", %{query: query, effective: zone} do
        reading = local(~N[2026-03-08 06:30:00], zone)
        midnight = local(~N[2026-03-08 00:00:00], zone)
        paid = fn test -> for {id, _a, b} <- @rows, b && test.(b), do: id end

        for {filter, expected} <- [
              {{"paid_at", @reading}, paid.(&(&1 == reading))},
              {{"paid_at", ~N[2026-03-08 06:30:00]}, paid.(&(&1 == reading))},
              {{"paid_at", {:in, [@reading]}}, paid.(&(&1 == reading))},
              {{"paid_at", {:>=, "2026-03-08"}}, paid.(&(DateTime.compare(&1, midnight) != :lt))},
              {{"paid_at", {:between, @reading, "2026-03-09"}},
               paid.(
                 &(DateTime.compare(&1, reading) != :lt and
                     DateTime.compare(&1, local(~N[2026-03-09 00:00:00], zone)) == :lt)
               )},
              {{Expr.coalesce(["created_at", "created_at"]), @reading},
               for({id, a, _b} <- @rows, a == reading, do: id)},
              {{Expr.coalesce(["paid_at", "created_at"]), @reading},
               for({id, a, b} <- @rows, (b || a) == reading, do: id)}
            ],
            do: assert({filter, ids(query, filter)} == {filter, expected})

        for {selector, expected} <- [
              {Expr.coalesce(["paid_at", Expr.lit(@reading)]), fn _a, b -> b || reading end},
              {Expr.coalesce(["created_at", Expr.lit(@reading)]), fn a, _b -> a || reading end},
              {Expr.nullif("paid_at", Expr.lit(@reading)),
               fn _a, b -> if b != reading, do: b end},
              {Expr.cast(Expr.lit(@reading), :utc_datetime), fn _a, _b -> reading end},
              {Expr.cast(Expr.coalesce(["created_at", Expr.lit(@reading)]), :utc_datetime),
               fn a, _b -> a || reading end},
              {Expr.cast(Expr.lit("2026-03-08"), :utc_datetime), fn _a, _b -> midnight end},
              {Expr.cast("local_at", :utc_datetime), fn _a, _b -> reading end},
              {Expr.cast("day", :utc_datetime), fn _a, _b -> midnight end},
              {Expr.cast("text", :utc_datetime), fn _a, _b -> reading end},
              {Expr.cast("zoned_text", :utc_datetime), fn _a, _b -> @instant end},
              {"with_default", fn _a, b -> b || reading end}
            ],
            do: assert({selector, values(query, selector)} == {selector, each_row(expected)})

        label = Expr.case_when([{{"paid_at", @reading}, Expr.lit("y")}], Expr.lit("n"))

        assert values(query, label) ==
                 each_row(fn _a, b -> if b == reading, do: "y", else: "n" end)
      end

      test "a value with a zone keeps its instant", %{query: query} do
        tokyo = DateTime.shift_zone!(@instant, "Asia/Tokyo", Tzdata.TimeZoneDatabase)

        for value <- [tokyo, "2026-03-08T15:30:00+09:00", "2026-03-08T06:30:00Z"],
            {filter, expected} <- [
              {{"created_at", value}, [1, 4]},
              {{"paid_at", value}, [1]},
              {{"created_at", {:in, [value]}}, [1, 4]},
              {Expr.not({"created_at", value}), [3, 5]},
              {{Expr.coalesce(["created_at", "paid_at"]), value}, [1, 4]},
              {{"first_at", value}, [1, 4]},
              {{Expr.nullif("created_at", Expr.lit(value)), :not_null}, [3, 5]}
            ],
            do: assert({filter, ids(query, filter)} == {filter, expected})
      end

      test "dates and text of an instant are in the effective zone", %{
        query: query,
        effective: zone
      } do
        date =
          &(&1 && &1 |> DateTime.shift_zone!(zone, Tzdata.TimeZoneDatabase) |> DateTime.to_date())

        for {selector, expected} <- [
              {Expr.cast("created_at", :date), fn a, _b -> date.(a) end},
              {Expr.cast("paid_at", :date), fn _a, b -> date.(b) end},
              {Expr.cast("first_at", :date), fn a, b -> date.(a || b) end},
              {Expr.cast("created_at", :string), fn a, _b -> local_text(a, zone) end},
              {Expr.concat(["created_at", Expr.lit(" 2026-03-08")]),
               fn a, _b -> "#{local_text(a, zone)} 2026-03-08" end},
              {Expr.cast(Expr.coalesce(["paid_at", "created_at"]), :string),
               fn a, b -> text(b || a, zone) end},
              {Expr.cast("paid_at", :string), fn _a, b -> text(b, zone) end},
              {Expr.concat(["paid_at", Expr.lit("!")]), fn _a, b -> "#{text(b, zone)}!" end},
              {"days", fn a, b -> a && b && Date.diff(date.(b), date.(a)) end},
              {"days_from_first", fn a, b -> b && Date.diff(date.(b), date.(a || b)) end}
            ],
            do: assert({selector, values(query, selector)} == {selector, each_row(expected)})
      end

      test "a naive column beside a reading without a zone is compared as stored", %{query: query} do
        assert ids(query, {"created_at", @reading}) == [1, 4]
        assert ids(query, {"created_at", {:in, [@reading]}}) == [1, 4]
      end

      test "a default of lag and lead is an instant in the form of the column", %{
        query: query,
        effective: zone
      } do
        reading = local(~N[2026-03-08 06:30:00], zone)

        for {default, expected} <- [
              {@reading, reading},
              {~N[2026-03-08 06:30:00], reading},
              {~D[2026-03-08], local(~N[2026-03-08 00:00:00], zone)},
              {"2026-03-08T15:30:00+09:00", @instant},
              {@instant, @instant}
            ],
            {field, earlier} <- [
              {"created_at", fn a, _b -> a end},
              {"paid_at", fn _a, b -> b end}
            ] do
          lagged = window(query, :lag, [field, 1, default])
          [[1, first] | _rest] = rows(lagged)
          assert {field, default, utc(first)} == {field, default, expected}

          later = window(query, :lead, [field, 1, default])

          assert {field, default, later |> rows() |> List.last() |> List.last() |> utc()} ==
                   {field, default, expected}

          # Read through a CTE and beside the other kind, it is still that instant.
          through =
            query
            |> Selecto.with_cte("w", fn -> lagged end,
              columns: ["id", "moment"],
              join: [type: :inner, owner_key: "id", related_key: "id"]
            )
            |> Selecto.select([Expr.coalesce(["w.moment", "paid_at"])])
            |> Selecto.order_by(["id"])

          before = [expected | each_row(earlier) |> Enum.drop(-1)]
          paid = each_row(fn _a, b -> b end)

          assert {field, default, through |> rows() |> List.flatten() |> Enum.map(&utc/1)} ==
                   {field, default, Enum.zip_with(before, paid, &(&1 || &2))}

          assert query
                 |> Selecto.with_cte("w", fn -> lagged end,
                   columns: ["id", "moment"],
                   join: [type: :inner, owner_key: "id", related_key: "id"]
                 )
                 |> Selecto.select(["id"])
                 |> Selecto.filter({"w.moment", expected})
                 |> Selecto.order_by(["id"])
                 |> rows()
                 |> List.flatten() ==
                   for({value, id} <- Enum.with_index(before, 1), value == expected, do: id)
        end
      end

      test "a window result is compared with a reading in the effective zone", %{
        query: query,
        effective: zone
      } do
        reading = local(~N[2026-03-08 06:30:00], zone)

        for {field, value} <- [{"created_at", fn a, _b -> a end}, {"paid_at", fn _a, b -> b end}] do
          found =
            query
            |> Selecto.select(["id"])
            |> Selecto.window_function(:first_value, [field],
              over: [partition_by: ["id"], order_by: ["id"]],
              as: "moment"
            )
            |> Selecto.qualify({"moment", {:>=, @reading}})
            |> Selecto.order_by(["id"])
            |> rows()

          expected =
            for {id, a, b} <- @rows,
                instant = value.(a, b),
                DateTime.compare(instant, reading) != :lt,
                do: id

          assert {field, Enum.map(found, &hd/1)} == {field, expected}
        end
      end

      test "a window is partitioned and ordered by the date in the effective zone", %{
        query: query,
        effective: zone
      } do
        date = &(&1 |> DateTime.shift_zone!(zone, Tzdata.TimeZoneDatabase) |> DateTime.to_date())
        days = for {_id, a, _b} <- @rows, a, do: date.(a)

        for {over, function, expected} <- [
              {[partition_by: ["created_day"]], :count,
               Enum.map(days, fn day -> Enum.count(days, &(&1 == day)) end)},
              {[order_by: ["created_day"]], :dense_rank,
               Enum.map(days, fn day ->
                 1 + (days |> Enum.uniq() |> Enum.count(&(Date.compare(&1, day) == :lt)))
               end)}
            ] do
          arguments = if function == :count, do: ["id"], else: []

          assert query
                 |> Selecto.select(["id"])
                 |> Selecto.filter({"created_at", :not_null})
                 |> Selecto.window_function(function, arguments, over: over, as: "n")
                 |> Selecto.order_by(["id"])
                 |> rows()
                 |> Enum.map(&List.last/1) == expected
        end
      end

      test "joins pair instants that are stored differently", %{query: query} do
        for {owner, related, expected} <- [
              {"created_at", "paid_at", [[1, 1], [3, 5], [4, 1], [5, 2]]},
              {"paid_at", "created_at", [[1, 1], [1, 4], [2, 5], [5, 3]]},
              {"created_at", "created_at", [[1, 1], [1, 4], [3, 3], [4, 1], [4, 4], [5, 5]]},
              {"paid_at", "paid_at", [[1, 1], [2, 2], [4, 4], [5, 5]]}
            ] do
          inner = query |> Selecto.select(["id", related])

          with_cte =
            Selecto.with_cte(query, "other", fn -> inner end,
              columns: ["id", related],
              join: [type: :inner, owner_key: owner, related_key: related]
            )

          subquery =
            Selecto.join_subquery(query, :other, inner,
              type: :inner,
              on: [%{left: owner, right: related}]
            )

          for joined <- [with_cte, subquery] do
            assert {owner, related, pairs(joined, "other.id")} == {owner, related, expected}

            # Columns that are stored alike are joined as they are, for their indexes.
            {sql, _params} = Selecto.to_sql(joined)
            assert {owner, related, sql =~ "AT TIME ZONE"} == {owner, related, owner != related}

            assert joined
                   |> Selecto.filter({"paid_at", {:ref, "other.#{related}"}})
                   |> pairs("other.id") ==
                     Enum.filter(expected, fn [left, right] ->
                       instant(left, "paid_at") == instant(right, related)
                     end)
          end
        end

        assert pairs(query, "same.id") == [[1, 1], [2, nil], [3, 5], [4, 1], [5, 2]]

        assert query |> Selecto.filter({"until.id", :not_null}) |> pairs("until.id") ==
                 [[1, 1], [4, 4], [5, 5]]
      end

      test "the steps of a recursive query hold instants as the first one does", %{query: query} do
        for first <- ["created_at", "paid_at"], step <- ["created_at", "paid_at"] do
          assert query
                 |> Selecto.with_recursive_cte("steps",
                   columns: ["id", "moment"],
                   base_query: fn ->
                     query |> Selecto.select(["id", first]) |> Selecto.filter({"id", 1})
                   end,
                   recursive_query: fn steps ->
                     query
                     |> Selecto.join(:steps,
                       source: steps.name,
                       type: :inner,
                       on: [%{left: "id", operator: ">", right: "id"}],
                       fields: %{"id" => %{type: :integer}}
                     )
                     |> Selecto.select(["id", step])
                   end,
                   join: [type: :inner, owner_key: "id", related_key: "id"]
                 )
                 |> Selecto.select(["id", Expr.coalesce(["steps.moment", "paid_at"])])
                 |> Selecto.order_by(["id"])
                 |> rows()
                 |> Enum.map(fn [id, moment] -> {id, utc(moment)} end)
                 |> Enum.uniq() ==
                   for(
                     {id, _a, b} <- @rows,
                     do: {id, instant(id, if(id == 1, do: first, else: step)) || b}
                   )
        end
      end

      test "the previous value of a recursive query is the instant that it exports", %{
        query: query
      } do
        for first <- ["created_at", "paid_at"],
            declared <- [%{type: :utc_datetime}, %{type: :unknown}],
            step <- [
              "steps.moment",
              Expr.coalesce(["steps.moment", "steps.moment"]),
              Expr.case_when([{{"id", 0}, {:field, "paid_at"}}], {:field, "steps.moment"})
            ] do
          moments =
            query
            |> Selecto.with_recursive_cte("steps",
              columns: ["id", "moment"],
              base_query: fn ->
                query |> Selecto.select(["id", first]) |> Selecto.filter({"id", 1})
              end,
              recursive_query: fn steps ->
                query
                |> Selecto.join(:steps,
                  source: steps.name,
                  type: :inner,
                  on: [%{left: "id", operator: ">", right: "id"}],
                  fields: %{"id" => %{type: :integer}, "moment" => declared}
                )
                |> Selecto.select(["id", step])
              end,
              join: [type: :inner, owner_key: "id", related_key: "id"]
            )
            |> Selecto.select(["steps.moment"])
            |> rows()
            |> List.flatten()
            |> Enum.map(&utc/1)
            |> Enum.uniq()

          assert {first, declared, step, moments} == {first, declared, step, [@instant]}
        end
      end

      test "a group key is the same expression wherever it is written", %{query: query} do
        for key <- [
              Expr.coalesce(["created_at", Expr.lit(@reading)]),
              Expr.coalesce(["paid_at", Expr.lit(@reading)]),
              Expr.nullif("paid_at", Expr.lit(@reading)),
              Expr.coalesce(["created_at", "paid_at"])
            ] do
          each = query |> values(key) |> Enum.frequencies()

          grouped =
            query
            |> Selecto.select([key, {:count, "id"}])
            |> Selecto.group_by([key])
            |> Selecto.order_by([key])
            |> rows()

          assert Map.new(grouped, fn [moment, count] -> {utc(moment), count} end) == each

          for again <- [
                Expr.cast(key, :string),
                Expr.case_when([{{key, :not_null}, {:literal, "a time"}}], {:literal, "none"})
              ] do
            assert query
                   |> Selecto.select([again])
                   |> Selecto.group_by([key])
                   |> rows()
                   |> length() ==
                     map_size(each)
          end

          rolled =
            query
            |> Selecto.select([key, {:count, "id"}])
            |> Selecto.group_by([{:rollup, [key]}])
            |> rows()

          assert length(rolled) == length(grouped) + 1
        end

        for key <- ["with_default", "first_at"] do
          assert query
                 |> Selecto.select([key])
                 |> Selecto.window_function(:row_number, [], over: [order_by: [key]], as: "place")
                 |> Selecto.group_by([key])
                 |> rows()
                 |> length() == query |> values(key) |> Enum.uniq() |> length()
        end
      end

      test "a value made of columns without a zone comes out as they do", %{query: query} do
        for selector <- [
              "created_at",
              "created_twice",
              Expr.coalesce(["created_at", "created_at"]),
              {:computed_value, ["coalesce", ["field", "created_at"], ["field", "created_at"]]}
            ] do
          assert [[%NaiveDateTime{} = moment]] =
                   query |> Selecto.select([selector]) |> Selecto.filter({"id", 1}) |> rows()

          assert utc(moment) == @instant
        end

        assert query
               |> Selecto.select(["paid_at"])
               |> Selecto.filter({"id", 1})
               |> Selecto.union(
                 query
                 |> Selecto.select(["created_twice"])
                 |> Selecto.filter({"id", 1})
               )
               |> rows()
               |> length() == 1

        assert ids(query, {"created_twice", {:ref, "paid_at"}}) == [1]
        assert ids(query, {"created_twice", @instant}) == [1, 4]
      end
    end
  end

  test "the two readings of a repeated hour are one group where the reading is shown" do
    query = connect("UTC")

    for {id, utc} <- [{11, "07:30:00"}, {12, "08:30:00"}],
        do:
          {:ok, _} =
            Adapter.execute(
              query.connection,
              "INSERT INTO instants (id, created_at, paid_at) VALUES " <>
                "(#{id}, '2026-11-01 #{utc}', '2026-11-01 #{utc}+00')",
              [],
              []
            )

    query = query |> Selecto.timezone("America/Denver") |> Selecto.filter({"id", {:>, 10}})

    groups = fn key ->
      query
      |> Selecto.select([key, {:count, "id"}])
      |> Selecto.group_by([key])
      |> Selecto.order_by([key])
      |> rows()
    end

    assert groups.("created_text") == [["2026-11-01 01:30:00", 2]]

    assert groups.({:datetime_format, "paid_at", "YYYY-MM-DD HH24:MI", %{}}) ==
             [["2026-11-01 01:30", 2]]

    # The column itself is shown as an instant, so it is grouped as one.
    for key <- ["created_at", "paid_at", "created_twice", "first_at"] do
      assert {key, for([moment, 1] <- groups.(key), do: utc(moment))} ==
               {key, [~U[2026-11-01 07:30:00Z], ~U[2026-11-01 08:30:00Z]]}
    end
  end

  test "a filter and an order on a column alone use its index" do
    query = connect("America/Denver")

    for sql <- [
          "INSERT INTO instants (id, created_at, paid_at) SELECT n, t, t FROM " <>
            "(SELECT n, timestamp '2020-01-01' + n * interval '1 hour' AS t FROM generate_series(10, 20000) n) s",
          "CREATE INDEX ON instants (created_at)",
          "CREATE INDEX ON instants (paid_at)",
          "ANALYZE instants"
        ],
        do: {:ok, _} = Adapter.execute(query.connection, sql, [], [])

    for field <- ["created_at", "paid_at"] do
      {sql, params} =
        query
        |> Selecto.select(["id"])
        |> Selecto.filter({field, {:>, @reading}})
        |> Selecto.order_by([field])
        |> Selecto.limit(5)
        |> Selecto.to_sql()

      {:ok, %{rows: plan}} = Adapter.execute(query.connection, "EXPLAIN " <> sql, params, [])
      plan = Enum.join(plan, "\n")
      assert plan =~ "Index Scan using instants_#{field}_idx"
      assert plan =~ "Index Cond"
      assert plan =~ "Sort Key: #{field}"
    end
  end

  defp connect(session) do
    {:ok, connection} =
      ConnectionOptions.options() |> Keyword.put(:pool_size, 1) |> Adapter.connect()

    for sql <- create(session), do: {:ok, _} = Adapter.execute(connection, sql, [], [])
    Selecto.configure!(domain(), connection, adapter: Adapter)
  end

  defp create(session) do
    values =
      Enum.map_join(@rows, ", ", fn {id, created, paid} ->
        "(#{id}, #{stored(created, "")}, #{stored(paid, "+00")}, " <>
          "'#{@reading}', '2026-03-08', '#{@reading}', '2026-03-08T15:30:00+09:00')"
      end)

    [
      "SET TimeZone = '#{session}'",
      "CREATE TEMP TABLE instants (id int, created_at timestamp, paid_at timestamptz, " <>
        "local_at timestamp, day date, text varchar, zoned_text varchar)",
      "INSERT INTO instants VALUES " <> values
    ]
  end

  defp stored(nil, _offset), do: "NULL"
  defp stored(instant, offset), do: "'#{DateTime.to_naive(instant)}#{offset}'"

  defp column(query, field),
    do: query |> Selecto.select([field]) |> Selecto.filter({field, :not_null})

  defp values(query, selector) do
    query
    |> Selecto.select([selector])
    |> Selecto.order_by(["id"])
    |> rows()
    |> Enum.map(fn [value] -> utc(value) end)
  end

  defp ids(query, filter) do
    query
    |> Selecto.select(["id"])
    |> Selecto.filter(filter)
    |> Selecto.order_by(["id"])
    |> rows()
    |> List.flatten()
  end

  defp rows(query) do
    assert {:ok, {rows, _columns, _aliases}} = Selecto.execute(query)
    rows
  end

  defp window(query, function, arguments) do
    query
    |> Selecto.select(["id"])
    |> Selecto.window_function(function, arguments, over: [order_by: ["id"]], as: "moment")
    |> Selecto.order_by(["id"])
  end

  defp pairs(query, field) do
    query
    |> Selecto.select(["id", field])
    |> Selecto.order_by(["id", field])
    |> rows()
  end

  defp instant(id, field) do
    {_id, created, paid} = List.keyfind(@rows, id, 0)
    if field == "created_at", do: created, else: paid
  end

  defp each_row(expected), do: for({_id, created, paid} <- @rows, do: expected.(created, paid))

  defp local(reading, zone) do
    reading
    |> DateTime.from_naive!(zone, Tzdata.TimeZoneDatabase)
    |> DateTime.shift_zone!("Etc/UTC")
  end

  # As PostgreSQL and DuckDB write one: 2026-03-07 23:30:00-07
  defp text(nil, _zone), do: nil

  defp text(instant, zone) do
    local = DateTime.shift_zone!(instant, zone, Tzdata.TimeZoneDatabase)
    "#{DateTime.to_naive(local)}#{local |> Calendar.strftime("%z") |> offset()}"
  end

  # The text of a column without a zone has no offset.
  defp local_text(nil, _zone), do: nil
  defp local_text(instant, zone), do: instant |> text(zone) |> binary_part(0, 19)

  defp offset(<<hours::binary-size(3), "00">>), do: hours
  defp offset(<<hours::binary-size(3), minutes::binary>>), do: hours <> ":" <> minutes

  defp utc(%NaiveDateTime{} = value), do: value |> DateTime.from_naive!("Etc/UTC") |> utc()
  defp utc(%DateTime{} = value), do: DateTime.truncate(value, :second)
  defp utc(value), do: value

  defp domain do
    created = ["field", "created_at"]
    paid = ["field", "paid_at"]

    columns = %{
      id: %{type: :integer},
      created_at: %{type: :utc_datetime, storage: :naive_utc},
      paid_at: %{type: :utc_datetime},
      local_at: %{type: :naive_datetime},
      day: %{type: :date},
      text: %{type: :string},
      zoned_text: %{type: :string},
      first_at: computed(:utc_datetime, ["coalesce", created, paid]),
      created_twice: computed(:utc_datetime, ["coalesce", created, created]),
      created_day: computed(:date, ["cast", created, "date"]),
      created_text: computed(:string, ["cast", created, "string"]),
      changed_at: computed(:utc_datetime, ["nullif", created, paid]),
      with_default:
        computed(:utc_datetime, ["coalesce", paid, ["literal", @reading, "utc_datetime"]]),
      days: computed(:integer, ["days_between", created, paid]),
      days_from_first: computed(:integer, ["days_between", ["coalesce", created, paid], paid])
    }

    relation = %{
      source_table: "instants",
      primary_key: :id,
      fields: [:id, :created_at, :paid_at],
      redact_fields: [],
      associations: %{},
      columns: Map.take(columns, [:id, :created_at, :paid_at])
    }

    %{
      name: "Instants",
      source: %{
        source_table: "instants",
        primary_key: :id,
        fields: Map.keys(columns),
        redact_fields: [],
        associations: %{
          same: %{
            queryable: :instants,
            field: :same,
            owner_key: :created_at,
            related_key: :paid_at
          },
          until: %{
            queryable: :instants,
            field: :until,
            owner_key: :paid_at,
            related_key: :paid_at,
            conditions: [%{left: :created_at, op: :gte, right: :paid_at, open: true}]
          }
        },
        columns: columns
      },
      schemas: %{instants: relation},
      joins: %{same: %{name: "Same", type: :left}, until: %{name: "Until", type: :left}}
    }
  end

  defp computed(type, expression),
    do: %{type: type, computed: %{kind: :expression, expression: expression}}
end
