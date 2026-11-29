defmodule SparkEx.Integration.Spark43Test do
  use ExUnit.Case

  @moduletag :integration
  @moduletag min_spark: "4.3"

  alias SparkEx.{Column, DataFrame, Nanos, Session}
  alias SparkEx.Functions, as: F

  @nanos_flag "spark.sql.timestampNanosTypes.enabled"

  setup do
    {:ok, session} = SparkEx.connect(url: System.fetch_env!("SPARK_REMOTE"))
    Process.unlink(session)
    on_exit(fn -> if Process.alive?(session), do: Session.stop(session) end)
    %{session: session}
  end

  defp one_row(df) do
    assert {:ok, [row]} = DataFrame.collect(df)
    row
  end

  describe "DataFrame.zip/2" do
    test "combines two projections of the same plan", %{session: session} do
      base = SparkEx.sql(session, "SELECT id, id * 10 AS tens FROM range(4)")
      left = DataFrame.select(base, [F.col("id")])
      right = DataFrame.select(base, [Column.alias_(F.expr("tens + 1"), "t1")])

      assert {:ok, rows} = left |> DataFrame.zip(right) |> DataFrame.collect()

      assert Enum.sort_by(rows, & &1["id"]) ==
               for(id <- 0..3, do: %{"id" => id, "t1" => id * 10 + 1})
    end

    test "rejects inputs that do not share a plan", %{session: session} do
      left = SparkEx.sql(session, "SELECT id AS a FROM range(3)")
      right = SparkEx.sql(session, "SELECT id AS b FROM range(5)")

      assert {:error, %SparkEx.Error.Remote{}} =
               left |> DataFrame.zip(right) |> DataFrame.collect()
    end
  end

  describe "functions" do
    test "strings, encoding and hashing", %{session: session} do
      df =
        SparkEx.sql(
          session,
          "SELECT CAST('foobar' AS BINARY) AS bin, 'MARTHA' AS l, 'MARHTA' AS r, " <>
            "'key' AS k, 'message' AS m"
        )

      row =
        df
        |> DataFrame.select([
          Column.alias_(F.to_base32("bin"), "b32"),
          Column.alias_(Column.cast(F.from_base32(F.to_base32("bin")), "string"), "back"),
          Column.alias_(F.jaro_winkler_similarity("l", "r"), "jw"),
          Column.alias_(F.hex(F.hmac("k", "m")), "mac"),
          Column.alias_(F.hex(F.hmac("k", "m", F.lit("SHA-1"))), "mac1")
        ])
        |> one_row()

      assert row["b32"] == "MZXW6YTBOI======"
      assert row["back"] == "foobar"
      assert_in_delta row["jw"], 0.9611111111111111, 1.0e-12
      assert row["mac"] == "6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A"
      assert row["mac1"] == "2088DF74D5F2146B48146CAF4965377E9D0BE3A4"
    end

    test "instr and regexp_replace take the new positional arguments", %{session: session} do
      row =
        session
        |> SparkEx.sql("SELECT 'abcabcabc' AS s, 'a1b2c3' AS d")
        |> DataFrame.select([
          Column.alias_(F.instr("s", "b"), "first"),
          Column.alias_(F.instr("s", "b", 3), "from3"),
          Column.alias_(F.instr("s", "b", 1, 3), "third"),
          Column.alias_(F.instr("s", "b", nil, 2), "second"),
          Column.alias_(F.regexp_replace("d", "\\d", "#"), "all"),
          Column.alias_(F.regexp_replace("d", "\\d", "#", 3), "from_pos")
        ])
        |> one_row()

      assert row["first"] == 2
      assert row["from3"] == 5
      assert row["third"] == 8
      assert row["second"] == 5
      assert row["all"] == "a#b#c#"
      assert row["from_pos"] == "a1b#c#"
    end

    test "collect_union and counter_diff", %{session: session} do
      arrays =
        SparkEx.sql(
          session,
          "SELECT * FROM VALUES (array(1, 2)), (array(2, 3)), (array(1)) AS t(v)"
        )

      row =
        arrays
        |> DataFrame.agg([Column.alias_(F.sort_array(F.collect_union("v")), "u")])
        |> one_row()

      assert row["u"] == [1, 2, 3]

      counters =
        SparkEx.sql(
          session,
          "SELECT * FROM VALUES (1, 100), (2, 200), (3, 400), (4, 50), (5, 100) AS t(t, c)"
        )

      window = SparkEx.Window.order_by(["t"])

      assert {:ok, rows} =
               counters
               |> DataFrame.select([
                 F.col("t"),
                 Column.alias_(Column.over(F.counter_diff("c"), window), "diff")
               ])
               |> DataFrame.collect()

      # The first row and the reset at t=4 (400 -> 50) yield NULL.
      assert rows |> Enum.sort_by(& &1["t"]) |> Enum.map(& &1["diff"]) ==
               [nil, 100, 200, nil, 50]
    end

    test "variant editing functions", %{session: session} do
      df =
        SparkEx.sql(
          session,
          ~s|SELECT parse_json('{"a": 1, "arr": [1, 2, 3]}') AS v, | <>
            ~s|parse_json('{"a": 1, "b": null, "c": [1, null]}') AS n, '$.a' AS path|
        )

      json = fn column, name -> Column.alias_(F.to_json(column), name) end

      row =
        df
        |> DataFrame.select([
          json.(F.variant_set("v", "$.a", F.lit(9)), "set"),
          json.(F.variant_set("v", "$.b", F.lit(2)), "set_new"),
          json.(F.variant_set("v", "$.b", F.lit(2), create_if_missing: false), "set_existing"),
          json.(F.try_variant_set("v", "$.b", F.lit(2)), "try_set"),
          json.(F.variant_insert("v", "$.b", F.lit(2)), "insert"),
          json.(F.try_variant_insert("v", "$.a", F.lit(2)), "try_insert_existing"),
          json.(F.variant_array_append("v", "$.arr", F.lit(4)), "append"),
          json.(F.try_variant_array_append("v", "$.arr", F.lit(4)), "try_append"),
          json.(F.variant_delete("v", "$.arr"), "delete"),
          json.(F.variant_delete("v", [F.col("path"), "$.arr"]), "delete_many"),
          json.(F.variant_strip_nulls("n"), "strip"),
          json.(F.variant_strip_nulls("n", include_arrays: false), "strip_objects")
        ])
        |> one_row()

      assert row["set"] == ~s|{"a":9,"arr":[1,2,3]}|
      assert row["set_new"] == ~s|{"a":1,"arr":[1,2,3],"b":2}|
      assert row["set_existing"] == ~s|{"a":1,"arr":[1,2,3]}|
      assert row["try_set"] == ~s|{"a":1,"arr":[1,2,3],"b":2}|
      assert row["insert"] == ~s|{"a":1,"arr":[1,2,3],"b":2}|
      assert row["try_insert_existing"] == nil
      assert row["append"] == ~s|{"a":1,"arr":[1,2,3,4]}|
      assert row["try_append"] == ~s|{"a":1,"arr":[1,2,3,4]}|
      assert row["delete"] == ~s|{"a":1}|
      assert row["delete_many"] == "{}"
      assert row["strip"] == ~s|{"a":1,"c":[1]}|
      assert row["strip_objects"] == ~s|{"a":1,"c":[1,null]}|
    end
  end

  describe "TIME(9)" do
    test "collects at full precision and round-trips as a literal", %{session: session} do
      :ok = Session.config_set(session, [{"spark.sql.timeType.enabled", "true"}])

      df =
        SparkEx.sql(session, "SELECT TIME'01:02:03.123456789' AS t9, TIME'01:02:03.123456' AS t6")

      assert {:ok, schema} = DataFrame.schema(df)
      assert SparkEx.Types.data_type_to_json(schema) =~ "time(9)"

      row = one_row(df)
      assert row["t9"] == Nanos.new(~T[01:02:03.123456], 789)
      assert row["t6"] == ~T[01:02:03.123456]

      literal = one_row(DataFrame.select(df, [Column.alias_(F.lit(row["t9"]), "lit")]))
      assert literal["lit"] == row["t9"]

      assert {:ok, explorer} = DataFrame.to_explorer(df)

      assert explorer["t9"] |> Explorer.Series.cast({:s, 64}) |> Explorer.Series.to_list() ==
               [3_723_123_456_789]
    end
  end

  describe "nanosecond timestamps (preview)" do
    setup %{session: session} do
      :ok =
        Session.config_set(session, [
          {@nanos_flag, "true"},
          {"spark.sql.timeType.enabled", "true"},
          {"spark.sql.session.timeZone", "Europe/Warsaw"}
        ])

      :ok
    end

    test "collect, literals and to_explorer keep all nine digits", %{session: session} do
      df =
        SparkEx.sql(
          session,
          "SELECT TIMESTAMP_NTZ'2020-01-01 13:24:35.123456789' AS ntz, " <>
            "CAST(TIMESTAMP_NTZ'1969-12-31 23:59:59.999999999' AS TIMESTAMP_LTZ(9)) AS ltz, " <>
            "array(TIMESTAMP_NTZ'2020-01-01 13:24:35.000000001') AS arr"
        )

      assert {:ok, schema} = DataFrame.schema(df)
      json = SparkEx.Types.data_type_to_json(schema)
      assert json =~ "timestamp_ntz(9)"
      assert json =~ "timestamp_ltz(9)"

      row = one_row(df)
      assert row["ntz"] == Nanos.new(~N[2020-01-01 13:24:35.123456], 789)
      assert to_string(row["ntz"]) == "2020-01-01T13:24:35.123456789"
      # 23:59:59.999999999 Warsaw wall time is one hour before the UTC instant.
      assert row["ltz"] == Nanos.new(~U[1969-12-31 22:59:59.999999Z], 999)
      assert row["arr"] == [Nanos.new(~N[2020-01-01 13:24:35.000000], 1)]

      literals =
        df
        |> DataFrame.select([
          Column.alias_(F.lit(row["ntz"]), "ntz"),
          Column.alias_(F.lit(row["ltz"]), "ltz"),
          Column.alias_(F.unix_nanos(F.lit(row["ntz"])), "unix"),
          Column.alias_(F.timestamp_nanos(F.lit(1_577_885_075_123_456_789)), "from_nanos")
        ])
        |> one_row()

      assert literals["ntz"] == row["ntz"]
      assert literals["ltz"] == row["ltz"]
      assert Decimal.equal?(literals["unix"], Decimal.new("1577885075123456789"))
      assert Nanos.to_integer(literals["from_nanos"]) == 1_577_885_075_123_456_789

      assert {:ok, explorer} =
               df |> DataFrame.select([F.col("ntz"), F.col("ltz")]) |> DataFrame.to_explorer()

      assert Explorer.DataFrame.dtypes(explorer)["ntz"] == {:naive_datetime, :nanosecond}
      assert Explorer.DataFrame.dtypes(explorer)["ltz"] == {:datetime, :nanosecond, "Etc/UTC"}

      assert explorer["ntz"] |> Explorer.Series.cast({:s, 64}) |> Explorer.Series.to_list() ==
               [Nanos.to_integer(row["ntz"])]

      assert explorer["ltz"] |> Explorer.Series.cast({:s, 64}) |> Explorer.Series.to_list() ==
               [Nanos.to_integer(row["ltz"])]
    end

    test "create_dataframe keeps nanoseconds from Nanos rows and Explorer frames", %{
      session: session
    } do
      value = Nanos.new(~N[2020-01-01 13:24:35.123456], 789)
      time = Nanos.new(~T[01:02:03.123456], 789)

      assert {:ok, from_rows} = SparkEx.create_dataframe(session, [%{"ts" => value, "t" => time}])
      assert one_row(from_rows) == %{"ts" => value, "t" => time}

      explorer =
        Explorer.DataFrame.new(
          ts:
            Explorer.Series.from_list([Nanos.to_integer(value)],
              dtype: {:naive_datetime, :nanosecond}
            )
        )

      assert {:ok, from_explorer} = SparkEx.create_dataframe(session, explorer)
      assert one_row(from_explorer) == %{"ts" => value}
    end

    test "create_dataframe honours precision 7 and 8", %{session: session} do
      for {value, type} <- [
            {Nanos.new(~N[2020-01-01 13:24:35.123456], 700, 7), :timestamp_ntz_nanos},
            {Nanos.new(~N[2020-01-01 13:24:35.123456], 780, 8), :timestamp_ntz_nanos},
            {Nanos.new(~U[2020-01-01 13:24:35.123456Z], 780, 8), :timestamp_ltz_nanos}
          ] do
        assert {:ok, df} = SparkEx.create_dataframe(session, [%{"t" => value}])

        assert {:ok, %{kind: {:struct, %{fields: [%{data_type: %{kind: {^type, declared}}}]}}}} =
                 DataFrame.schema(df)

        assert declared.precision == value.precision
        assert one_row(df) == %{"t" => value}
      end

      nanos =
        Explorer.Series.cast(
          Explorer.Series.from_list([1_577_885_075_123_456_789]),
          {:naive_datetime, :nanosecond}
        )

      assert {:ok, df} =
               SparkEx.create_dataframe(session, Explorer.DataFrame.new(%{"t" => nanos}),
                 schema: "t TIMESTAMP_NTZ(8)"
               )

      assert one_row(df) == %{"t" => Nanos.new(~N[2020-01-01 13:24:35.123456], 780, 8)}
    end

    test "nanoseconds survive next to, and inside, complex columns", %{session: session} do
      ntz = Nanos.new(~N[2020-01-01 13:24:35.123456], 789, 9)
      time = Nanos.new(~T[13:24:35.123456], 789, 9)

      assert {:ok, df} =
               SparkEx.create_dataframe(session, [%{"l" => [1, 2], "t" => ntz, "c" => time}])

      assert one_row(df) == %{"l" => [1, 2], "t" => ntz, "c" => time}

      assert {:ok, df} = SparkEx.create_dataframe(session, [%{"l" => [ntz, nil]}])
      assert one_row(df) == %{"l" => [ntz, nil]}

      nanos =
        Explorer.Series.cast(
          Explorer.Series.from_list([1_577_885_075_123_456_789]),
          {:naive_datetime, :nanosecond}
        )

      frame = Explorer.DataFrame.new(%{"l" => Explorer.Series.from_list([[1, 2]]), "t" => nanos})
      assert {:ok, df} = SparkEx.create_dataframe(session, frame)
      assert one_row(df) == %{"l" => [1, 2], "t" => ntz}
    end

    test "the flag is read when the frame is created, not from a cache", %{session: session} do
      {:ok, fresh} = SparkEx.new_session(session)
      Process.unlink(fresh)
      on_exit(fn -> if Process.alive?(fresh), do: Session.stop(fresh) end)

      # Warm the session's cached local-relation configs while the flag is off.
      assert {:ok, warm} = SparkEx.create_dataframe(fresh, [%{"a" => 1}])
      assert one_row(warm) == %{"a" => 1}

      # A SQL SET does not go through Session.config_set/2.
      assert {:ok, _} = fresh |> SparkEx.sql("SET #{@nanos_flag}=true") |> DataFrame.collect()

      nanos =
        Explorer.Series.cast(
          Explorer.Series.from_list([1_577_885_075_123_456_789]),
          {:naive_datetime, :nanosecond}
        )

      assert {:ok, df} = SparkEx.create_dataframe(fresh, Explorer.DataFrame.new(%{"t" => nanos}))
      assert one_row(df) == %{"t" => Nanos.new(~N[2020-01-01 13:24:35.123456], 789, 9)}
    end

    test "an Explorer frame with an explicit microsecond schema is truncated", %{
      session: session
    } do
      nanos =
        Explorer.Series.cast(
          Explorer.Series.from_list([1_577_885_075_123_456_789]),
          {:naive_datetime, :nanosecond}
        )

      assert {:ok, df} =
               SparkEx.create_dataframe(session, Explorer.DataFrame.new(%{"t" => nanos}),
                 schema: "t TIMESTAMP_NTZ"
               )

      assert one_row(df) == %{"t" => ~N[2020-01-01 13:24:35.123456]}
    end

    test "an Explorer frame falls back to microseconds when the flag is off", %{session: session} do
      :ok = Session.config_set(session, [{@nanos_flag, "false"}])

      explorer =
        Explorer.DataFrame.new(
          ts:
            Explorer.Series.from_list([1_577_885_075_123_456_789],
              dtype: {:naive_datetime, :nanosecond}
            )
        )

      assert {:ok, df} = SparkEx.create_dataframe(session, explorer)
      assert one_row(df) == %{"ts" => ~N[2020-01-01 13:24:35.123456]}
    end
  end

  describe "sessions and operation IDs" do
    test "new_session starts from server defaults", %{session: session} do
      :ok = Session.config_set(session, [{"spark.sql.shuffle.partitions", "7"}])

      DataFrame.create_or_replace_temp_view(
        SparkEx.sql(session, "SELECT 1 AS x"),
        "spark43_new_session_view"
      )

      assert {:ok, fresh} = SparkEx.new_session(session)
      Process.unlink(fresh)
      on_exit(fn -> if Process.alive?(fresh), do: Session.stop(fresh) end)

      assert Session.get_state(fresh).session_id != Session.get_state(session).session_id
      assert {:ok, [{_, value}]} = Session.config_get(fresh, ["spark.sql.shuffle.partitions"])
      assert value != "7"

      assert {:error, _} =
               fresh
               |> SparkEx.sql("SELECT * FROM spark43_new_session_view")
               |> DataFrame.collect()

      assert {:ok, [%{"x" => 1}]} =
               session
               |> SparkEx.sql("SELECT * FROM spark43_new_session_view")
               |> DataFrame.collect()
    end

    test "results and errors are attributed to their operation", %{session: session} do
      test_pid = self()
      df = SparkEx.sql(session, "SELECT 1 AS x")

      assert {:ok, [%{"x" => 1}]} =
               DataFrame.collect(df, on_operation_id: &send(test_pid, {:operation_id, &1}))

      assert_received {:operation_id, operation_id}
      assert {:ok, ^operation_id} = DataFrame.last_operation_id(df)

      failing = SparkEx.sql(session, "SELECT raise_error('boom') AS x")
      assert {:error, %SparkEx.Error.Remote{operation_id: failed_id}} = DataFrame.collect(failing)
      assert is_binary(failed_id)
      assert failed_id != operation_id
      assert {:ok, ^failed_id} = DataFrame.last_operation_id(df)
    end

    test "a new session outlives the session it was started from", %{session: session} do
      {:ok, other} = SparkEx.new_session(session)
      Process.unlink(other)
      on_exit(fn -> if Process.alive?(other), do: Session.stop(other) end)

      ref = Process.monitor(session)
      Session.stop(session)
      assert_receive {:DOWN, ^ref, :process, _pid, _reason}, 15_000

      assert Process.alive?(other)
      assert {:ok, [%{"x" => 1}]} = other |> SparkEx.sql("SELECT 1 AS x") |> DataFrame.collect()
    end

    test "to_local_iterator reports its operation ID", %{session: session} do
      test_pid = self()
      df = SparkEx.sql(session, "SELECT 1 AS x")

      assert {:ok, stream} =
               DataFrame.to_local_iterator(df,
                 on_operation_id: &send(test_pid, {:operation_id, &1})
               )

      assert [ok: %{"x" => 1}] = Enum.to_list(stream)
      assert_received {:operation_id, operation_id}
      assert {:ok, ^operation_id} = DataFrame.last_operation_id(df)
    end

    test "a failing :on_operation_id callback does not affect the action", %{session: session} do
      df = SparkEx.sql(session, "SELECT 1 AS x")

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, [%{"x" => 1}]} =
                   DataFrame.collect(df, on_operation_id: fn _id -> raise "boom" end)
        end)

      assert log =~ ":on_operation_id callback raised: boom"
      assert Process.alive?(session)
    end

    test "non-reattachable telemetry reports the operation ID that was sent", %{
      session: session
    } do
      test_pid = self()
      handler = "spark43-rpc-stop-#{System.unique_integer([:positive])}"

      :telemetry.attach(
        handler,
        [:spark_ex, :rpc, :stop],
        fn _event, _measurements, metadata, _config -> send(test_pid, {:rpc_stop, metadata}) end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      df = SparkEx.sql(session, "SELECT 1 AS x")

      assert {:ok, [%{"x" => 1}]} =
               DataFrame.collect(df,
                 reattachable: false,
                 on_operation_id: &send(test_pid, {:operation_id, &1})
               )

      assert_received {:operation_id, operation_id}
      assert_received {:rpc_stop, %{operation_id: ^operation_id}}
      assert {:ok, ^operation_id} = DataFrame.last_operation_id(df)
    end
  end
end
