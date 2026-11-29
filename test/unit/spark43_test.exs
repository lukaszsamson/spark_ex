defmodule SparkEx.Spark43Test do
  @moduledoc """
  Unit coverage for the Spark 4.3 additions: the Zip relation, new and widened
  functions, nanosecond temporal types/values, operation IDs, the reattachable
  stream segment deadline and `new_session/1`.
  """
  use ExUnit.Case, async: false

  import SparkEx.Test.PlanHelpers

  alias GRPC.RPCError
  alias Spark.Connect.{DataType, ExecutePlanResponse, Expression, Plan}
  alias SparkEx.{Column, DataFrame, Functions, Nanos, Types}
  alias SparkEx.Connect.{Client, PlanEncoder, ResultDecoder, TypeMapper}
  alias SparkEx.Error.Remote

  defp fn_expr(%Column{expr: {:fn, name, args, _distinct}}), do: {name, args}

  defp encode_literal(value) do
    {%Plan{op_type: {:root, relation}}, _} =
      PlanEncoder.encode({:project, {:sql, "SELECT 1", []}, [{:lit, value}]}, 0)

    {:project, %{expressions: [%Expression{expr_type: {:literal, literal}}]}} = relation.rel_type
    literal.literal_type
  end

  describe "DataFrame.zip/2" do
    test "encodes both inputs into a Zip relation" do
      base = DataFrame.new(self(), {:sql, "SELECT 1 AS a, 2 AS b", []})
      left = DataFrame.select(base, [Functions.col("a")])
      right = DataFrame.select(base, [Functions.col("b")])

      zipped = DataFrame.zip(left, right)
      assert {:zip, {:project, _, _}, {:project, _, _}} = unwrap_plan(zipped)

      {%Plan{op_type: {:root, encoded}}, _} = PlanEncoder.encode(zipped.plan, 0)
      assert {:zip, %Spark.Connect.Zip{left: l, right: r}} = encoded.rel_type
      assert {:project, _} = l.rel_type
      assert {:project, _} = r.rel_type
      assert l.common.plan_id == elem(left.plan, 1)
      assert r.common.plan_id == elem(right.plan, 1)
    end

    test "rejects DataFrames from different sessions" do
      left = DataFrame.new(self(), {:sql, "SELECT 1", []})
      right = DataFrame.new(:other_session, {:sql, "SELECT 1", []})

      assert_raise ArgumentError, ~r/different sessions/, fn -> DataFrame.zip(left, right) end
    end
  end

  describe "new functions" do
    test "simple registry functions" do
      assert {"to_base32", [{:col, "c"}]} = fn_expr(Functions.to_base32("c"))
      assert {"from_base32", [{:col, "c"}]} = fn_expr(Functions.from_base32("c"))
      assert {"unix_nanos", [{:col, "c"}]} = fn_expr(Functions.unix_nanos("c"))
      assert {"timestamp_nanos", [{:col, "c"}]} = fn_expr(Functions.timestamp_nanos("c"))
      assert {"collect_union", [{:col, "c"}]} = fn_expr(Functions.collect_union("c"))

      assert {"jaro_winkler_similarity", [{:col, "a"}, {:col, "b"}]} =
               fn_expr(Functions.jaro_winkler_similarity("a", "b"))
    end

    test "hmac takes an optional algorithm column" do
      assert {"hmac", [{:col, "k"}, {:col, "m"}]} = fn_expr(Functions.hmac("k", "m"))

      assert {"hmac", [{:col, "k"}, {:col, "m"}, {:lit, "SHA512"}]} =
               fn_expr(Functions.hmac("k", "m", Functions.lit("SHA512")))
    end

    test "counter_diff takes an optional start time column" do
      assert {"counter_diff", [{:col, "v"}]} = fn_expr(Functions.counter_diff("v"))

      assert {"counter_diff", [{:col, "v"}, {:col, "st"}]} =
               fn_expr(Functions.counter_diff("v", "st"))
    end

    test "variant path arguments are literals, values are columns" do
      assert {"variant_insert", [{:col, "v"}, {:lit, "$.a"}, {:col, "x"}]} =
               fn_expr(Functions.variant_insert("v", "$.a", "x"))

      assert {"try_variant_insert", [{:col, "v"}, {:col, "p"}, {:lit, 1}]} =
               fn_expr(Functions.try_variant_insert("v", Functions.col("p"), Functions.lit(1)))

      assert {"variant_array_append", [{:col, "v"}, {:lit, "$.a"}, {:col, "x"}]} =
               fn_expr(Functions.variant_array_append("v", "$.a", "x"))

      assert {"try_variant_array_append", [_, {:lit, "$.a"}, _]} =
               fn_expr(Functions.try_variant_array_append("v", "$.a", "x"))
    end

    test "variant_set sends create_if_missing, defaulting to true" do
      assert {"variant_set", [{:col, "v"}, {:lit, "$.a"}, {:col, "x"}, {:lit, true}]} =
               fn_expr(Functions.variant_set("v", "$.a", "x"))

      assert {"try_variant_set", [_, _, _, {:lit, false}]} =
               fn_expr(Functions.try_variant_set("v", "$.a", "x", create_if_missing: false))

      assert_raise ArgumentError, ~r/unknown variant_set options/, fn ->
        Functions.variant_set("v", "$.a", "x", create: false)
      end

      assert_raise ArgumentError, ~r/must be a boolean/, fn ->
        Functions.variant_set("v", "$.a", "x", create_if_missing: "no")
      end
    end

    test "variant_delete accepts one or many paths and rejects none" do
      assert {"variant_delete", [{:col, "v"}, {:lit, "$.a"}]} =
               fn_expr(Functions.variant_delete("v", "$.a"))

      assert {"variant_delete", [{:col, "v"}, {:lit, "$.a"}, {:col, "p"}]} =
               fn_expr(Functions.variant_delete("v", ["$.a", Functions.col("p")]))

      assert_raise ArgumentError, ~r/at least one path/, fn ->
        Functions.variant_delete("v", [])
      end

      assert_raise ArgumentError, ~r/string literal or a Column/, fn ->
        Functions.variant_delete("v", [1])
      end
    end

    test "variant_strip_nulls sends include_arrays, defaulting to true" do
      assert {"variant_strip_nulls", [{:col, "v"}, {:lit, true}]} =
               fn_expr(Functions.variant_strip_nulls("v"))

      assert {"variant_strip_nulls", [{:col, "v"}, {:lit, false}]} =
               fn_expr(Functions.variant_strip_nulls("v", include_arrays: false))
    end
  end

  describe "widened signatures" do
    test "instr keeps the 2-argument form and adds start/occurrence" do
      assert {"instr", [{:col, "s"}, {:lit, "b"}]} = fn_expr(Functions.instr("s", "b"))
      assert {"instr", [_, _, {:lit, 2}]} = fn_expr(Functions.instr("s", "b", 2))
      assert {"instr", [_, _, {:lit, 2}, {:lit, 3}]} = fn_expr(Functions.instr("s", "b", 2, 3))

      # occurrence without start: start defaults to 1, as in PySpark.
      assert {"instr", [_, _, {:lit, 1}, {:lit, 3}]} = fn_expr(Functions.instr("s", "b", nil, 3))

      assert {"instr", [_, _, {:col, "st"}]} =
               fn_expr(Functions.instr("s", "b", Functions.col("st")))

      assert_raise ArgumentError, ~r/instr :start must be an integer or a Column/, fn ->
        apply(Functions, :instr, ["s", "b", "2"])
      end
    end

    test "regexp_replace keeps the 3-argument form and adds position" do
      assert {"regexp_replace", [{:col, "s"}, {:lit, "a+"}, {:lit, "x"}]} =
               fn_expr(Functions.regexp_replace("s", "a+", "x"))

      assert {"regexp_replace", [_, _, _, {:lit, 4}]} =
               fn_expr(Functions.regexp_replace("s", "a+", "x", 4))

      assert {"regexp_replace", [_, {:col, "p"}, {:col, "r"}, {:col, "pos"}]} =
               fn_expr(
                 Functions.regexp_replace(
                   "s",
                   Functions.col("p"),
                   Functions.col("r"),
                   Functions.col("pos")
                 )
               )
    end
  end

  describe "nanosecond timestamp types" do
    test "Types renders DDL, JSON and proto" do
      schema =
        Types.struct_type([
          Types.struct_field("ltz", {:timestamp_ltz, 9}),
          Types.struct_field("ntz", {:timestamp_ntz, 7}),
          Types.struct_field("t", {:time, 9})
        ])

      assert Types.to_ddl(schema) =~ "ltz TIMESTAMP_LTZ(9)"
      assert Types.to_ddl(schema) =~ "ntz TIMESTAMP_NTZ(7)"
      assert Types.to_ddl(schema) =~ "t TIME(9)"

      json = Types.to_json(schema)
      assert json =~ ~s|"timestamp_ltz(9)"|
      assert json =~ ~s|"timestamp_ntz(7)"|

      assert %DataType{kind: {:struct, %DataType.Struct{fields: [ltz, ntz, _time]}}} =
               Types.to_proto(schema)

      assert {:timestamp_ltz_nanos, %DataType.TimestampLTZNanos{precision: 9}} =
               ltz.data_type.kind

      assert {:timestamp_ntz_nanos, %DataType.TimestampNTZNanos{precision: 7}} =
               ntz.data_type.kind
    end

    test "proto types render back to JSON with the default precision" do
      proto = %DataType{kind: {:timestamp_ntz_nanos, %DataType.TimestampNTZNanos{}}}
      assert Types.data_type_to_json(proto) =~ "timestamp_ntz(9)"
    end

    test "parse_ddl_type handles precision forms and defers the ambiguous ones" do
      assert {:ok, %DataType{kind: {:timestamp_ntz_nanos, %{precision: 9}}}} =
               Types.parse_ddl_type("timestamp_ntz(9)")

      assert {:ok, %DataType{kind: {:timestamp_ltz_nanos, %{precision: 8}}}} =
               Types.parse_ddl_type("TIMESTAMP_LTZ( 8 )")

      assert {:ok, %DataType{kind: {:time, %{precision: 9}}}} = Types.parse_ddl_type("TIME(9)")
      assert {:ok, %DataType{kind: {:timestamp, _}}} = Types.parse_ddl_type("TIMESTAMP_LTZ")

      # Precision 0..6 is not a nanos type, and TIMESTAMP(p) depends on the
      # server's default timestamp type: both go to the server's parser.
      assert :error = Types.parse_ddl_type("TIMESTAMP_NTZ(6)")
      assert :error = Types.parse_ddl_type("TIMESTAMP(9)")
      assert :error = Types.parse_ddl_type("TIME(10)")
    end

    test "TypeMapper keeps the nanosecond unit for Explorer" do
      ntz = %DataType{kind: {:timestamp_ntz_nanos, %DataType.TimestampNTZNanos{precision: 9}}}
      ltz = %DataType{kind: {:timestamp_ltz_nanos, %DataType.TimestampLTZNanos{precision: 7}}}

      assert {:ok, {:naive_datetime, :nanosecond}} = TypeMapper.to_explorer_dtype(ntz)
      assert {:ok, {:datetime, :nanosecond, "Etc/UTC"}} = TypeMapper.to_explorer_dtype(ltz)
    end

    test "explorer_schema_to_ddl emits nanos types only when asked" do
      dtypes = [
        {"a", {:naive_datetime, :nanosecond}},
        {"b", {:datetime, :nanosecond, "Etc/UTC"}},
        {"c", {:naive_datetime, :microsecond}},
        {"d", {:list, {:naive_datetime, :nanosecond}}},
        {"e", :time}
      ]

      assert TypeMapper.explorer_schema_to_ddl(dtypes) ==
               "a TIMESTAMP_NTZ, b TIMESTAMP, c TIMESTAMP_NTZ, d ARRAY<TIMESTAMP_NTZ>, e TIME"

      assert TypeMapper.explorer_schema_to_ddl(dtypes,
               timestamp_nanos: true,
               overrides: %{"e" => "TIME(9)"}
             ) ==
               "a TIMESTAMP_NTZ(9), b TIMESTAMP_LTZ(9), c TIMESTAMP_NTZ, " <>
                 "d ARRAY<TIMESTAMP_NTZ(9)>, e TIME(9)"
    end
  end

  describe "SparkEx.Nanos" do
    test "round-trips integers for every kind, including pre-epoch values" do
      for {kind, value} <- [
            {:timestamp_ntz, 1_700_000_000_123_456_789},
            {:timestamp_ltz, 1_700_000_000_123_456_789},
            {:timestamp_ntz, -1},
            {:timestamp_ltz, -1_000_000_001},
            {:time, 3_723_123_456_789},
            {:time, 0}
          ] do
        nanos = Nanos.from_integer(value, kind)
        assert Nanos.kind(nanos) == kind
        assert Nanos.to_integer(nanos) == value
        assert nanos.nanosecond in 0..999
      end
    end

    test "keeps the microsecond value and the remainder separately" do
      nanos = Nanos.from_integer(1_700_000_000_123_456_789, :timestamp_ntz)
      assert nanos.value == ~N[2023-11-14 22:13:20.123456]
      assert nanos.nanosecond == 789
      assert to_string(nanos) == "2023-11-14T22:13:20.123456789"

      assert to_string(Nanos.from_integer(-1, :timestamp_ltz)) == "1969-12-31T23:59:59.999999999Z"
      assert to_string(Nanos.from_integer(3_723_000_000_010, :time, 8)) == "01:02:03.00000001"
    end

    test "truncates digits beyond the declared precision" do
      assert Nanos.from_integer(1_123_456_789, :timestamp_ntz, 7).nanosecond == 700
      assert Nanos.from_integer(1_123_456_789, :timestamp_ntz, 8).nanosecond == 780
    end

    test "new/3 normalizes to UTC and validates its arguments" do
      {:ok, warsaw, _} = DateTime.from_iso8601("2024-01-02T03:04:05.123456+01:00")
      nanos = Nanos.new(warsaw, 7)
      assert nanos.value == ~U[2024-01-02 02:04:05.123456Z]
      assert Nanos.new(~T[01:02:03], 5).value == ~T[01:02:03.000000]

      assert_raise ArgumentError, ~r/does not fit precision 7/, fn ->
        Nanos.new(~T[01:02:03], 5, 7)
      end

      assert_raise ArgumentError, fn -> apply(Nanos, :new, [~D[2024-01-01]]) end
      assert_raise ArgumentError, fn -> Nanos.new(~T[01:02:03], 1000) end
      assert_raise ArgumentError, fn -> Nanos.from_integer(-1, :time) end
    end
  end

  describe "nanosecond literals" do
    test "timestamps use the dedicated nanos literal arms" do
      ntz = Nanos.from_integer(1_700_000_000_123_456_789, :timestamp_ntz, 9)

      assert {:timestamp_ntz_nanos,
              %Expression.Literal.TimestampNTZNanos{
                epoch_micros: 1_700_000_000_123_456,
                nanos_within_micro: 789,
                precision: 9
              }} = encode_literal(ntz)

      ltz = Nanos.from_integer(-1, :timestamp_ltz, 9)

      assert {:timestamp_ltz_nanos,
              %Expression.Literal.TimestampLTZNanos{
                epoch_micros: -1,
                nanos_within_micro: 999,
                precision: 9
              }} = encode_literal(ltz)
    end

    test "TIME(7..9) rides the Time literal with its precision" do
      assert {:time, %Expression.Literal.Time{nano: 3_723_123_456_789, precision: 9}} =
               encode_literal(Nanos.from_integer(3_723_123_456_789, :time))
    end

    test "plain Elixir temporals keep their microsecond literals" do
      assert {:timestamp_ntz, _micros} = encode_literal(~N[2024-01-02 03:04:05.123456])
      assert {:timestamp, _micros} = encode_literal(~U[2024-01-02 03:04:05.123456Z])
    end

    test "observed-metric literals decode losslessly" do
      ntz = %Expression.Literal{
        literal_type:
          {:timestamp_ntz_nanos,
           %Expression.Literal.TimestampNTZNanos{epoch_micros: -1, nanos_within_micro: 999}}
      }

      assert SparkEx.Observation.decode_literal(ntz) == Nanos.from_integer(-1, :timestamp_ntz)

      time9 = %Expression.Literal{
        literal_type: {:time, %Expression.Literal.Time{nano: 3_723_123_456_789, precision: 9}}
      }

      assert SparkEx.Observation.decode_literal(time9) ==
               Nanos.from_integer(3_723_123_456_789, :time)

      time6 = %Expression.Literal{
        literal_type: {:time, %Expression.Literal.Time{nano: 3_723_123_456_000, precision: 6}}
      }

      assert SparkEx.Observation.decode_literal(time6) == ~T[01:02:03.123456]
    end
  end

  describe "row decoding at nanosecond precision" do
    @nanos 1_700_000_000_123_456_789
    @time_nanos 3_723_123_456_789

    defp field(name, kind) do
      %DataType.StructField{name: name, data_type: %DataType{kind: kind}, nullable: true}
    end

    defp wire_schema(fields) do
      %DataType{kind: {:struct, %DataType.Struct{fields: fields}}}
    end

    defp decode(df, schema) do
      session = %SparkEx.Session{session_id: "s", server_side_session_id: nil}

      responses = [
        {:ok,
         %ExecutePlanResponse{
           session_id: "s",
           schema: schema,
           response_type:
             {:arrow_batch,
              %ExecutePlanResponse.ArrowBatch{
                row_count: Explorer.DataFrame.n_rows(df),
                data: Explorer.DataFrame.dump_ipc_stream!(df)
              }}
         }},
        {:ok,
         %ExecutePlanResponse{
           session_id: "s",
           response_type: {:result_complete, %ExecutePlanResponse.ResultComplete{}}
         }}
      ]

      {:ok, %{rows: rows}} = ResultDecoder.decode_stream(responses, session)
      rows
    end

    test "top-level columns declared with precision 7..9 decode to SparkEx.Nanos" do
      df =
        Explorer.DataFrame.new(
          ntz: Explorer.Series.from_list([@nanos, nil], dtype: {:naive_datetime, :nanosecond}),
          ltz:
            Explorer.Series.from_list([@nanos, -1],
              dtype: {:datetime, :nanosecond, "Europe/Warsaw"}
            ),
          t9: Explorer.Series.from_list([@time_nanos, nil], dtype: :time),
          t6: Explorer.Series.from_list([@time_nanos, nil], dtype: :time)
        )

      schema =
        wire_schema([
          field("ntz", {:timestamp_ntz_nanos, %DataType.TimestampNTZNanos{precision: 9}}),
          field("ltz", {:timestamp_ltz_nanos, %DataType.TimestampLTZNanos{}}),
          field("t9", {:time, %DataType.Time{precision: 9}}),
          field("t6", {:time, %DataType.Time{precision: 6}})
        ])

      assert [first, second] = decode(df, schema)

      assert first["ntz"] == Nanos.from_integer(@nanos, :timestamp_ntz)
      # LTZ is an instant: the session time zone of the Arrow column does not
      # change the UTC value.
      assert first["ltz"] == Nanos.from_integer(@nanos, :timestamp_ltz)
      assert first["t9"] == Nanos.from_integer(@time_nanos, :time)
      # Precision 0..6 keeps the plain Elixir struct.
      assert first["t6"] == ~T[01:02:03.123456]

      assert second["ntz"] == nil
      assert second["ltz"] == Nanos.from_integer(-1, :timestamp_ltz)
      assert second["t9"] == nil
    end

    test "nanosecond leaves nested in arrays and structs decode losslessly" do
      df =
        Explorer.DataFrame.new(
          arr:
            Explorer.Series.from_list([[@nanos, nil], []],
              dtype: {:list, {:naive_datetime, :nanosecond}}
            ),
          st:
            [%{"x" => @time_nanos, "y" => 1}, %{"x" => nil, "y" => 2}]
            |> Explorer.Series.from_list(dtype: {:struct, [{"x", {:s, 64}}, {"y", {:s, 64}}]})
            |> Explorer.Series.cast({:struct, [{"x", :time}, {"y", {:s, 64}}]})
        )

      nanos_type = %DataType{
        kind: {:timestamp_ntz_nanos, %DataType.TimestampNTZNanos{precision: 9}}
      }

      schema =
        wire_schema([
          field("arr", {:array, %DataType.Array{element_type: nanos_type}}),
          field(
            "st",
            {:struct,
             %DataType.Struct{
               fields: [
                 field("x", {:time, %DataType.Time{precision: 8}}),
                 field("y", {:long, %DataType.Long{}})
               ]
             }}
          )
        ])

      assert [first, second] = decode(df, schema)
      assert first["arr"] == [Nanos.from_integer(@nanos, :timestamp_ntz), nil]
      assert first["st"] == %{"x" => Nanos.from_integer(@time_nanos, :time, 8), "y" => 1}
      assert second["arr"] == []
      assert second["st"] == %{"x" => nil, "y" => 2}
    end

    test "without a wire schema nanosecond timestamp dtypes still decode losslessly" do
      df =
        Explorer.DataFrame.new(
          ntz: Explorer.Series.from_list([@nanos], dtype: {:naive_datetime, :nanosecond}),
          n: Explorer.Series.from_list([1])
        )

      assert [%{"ntz" => ntz, "n" => 1}] = decode(df, nil)
      assert ntz == Nanos.from_integer(@nanos, :timestamp_ntz)
    end
  end

  describe "create_dataframe with nanosecond values" do
    test "rows of SparkEx.Nanos build nanosecond columns declared with their precision" do
      rows = [
        %{"ts" => Nanos.from_integer(@nanos, :timestamp_ntz), "t" => nil, "n" => 1},
        %{"ts" => nil, "t" => Nanos.from_integer(@time_nanos, :time, 8), "n" => 2}
      ]

      assert {:ok, {:local_relation, bytes, ddl, _df}} =
               SparkEx.Session.__prepare_local_data__(rows)

      assert ddl =~ "ts TIMESTAMP_NTZ(9)"
      assert ddl =~ "t TIME(8)"
      assert ddl =~ "n BIGINT"

      decoded = Explorer.DataFrame.load_ipc_stream!(bytes)
      assert Explorer.DataFrame.dtypes(decoded)["ts"] == {:naive_datetime, :nanosecond}

      assert decoded["ts"] |> Explorer.Series.cast({:s, 64}) |> Explorer.Series.to_list() ==
               [@nanos, nil]

      assert decoded["t"] |> Explorer.Series.cast({:s, 64}) |> Explorer.Series.to_list() ==
               [nil, @time_nanos - rem(@time_nanos, 10)]
    end

    test "mixing Nanos with other values in a column is rejected" do
      rows = [
        %{"ts" => Nanos.from_integer(1, :timestamp_ntz)},
        %{"ts" => ~N[2024-01-01 00:00:00]}
      ]

      assert {:error, {:invalid_data, message}} = SparkEx.Session.__prepare_local_data__(rows)
      assert message =~ "mixes SparkEx.Nanos"
    end

    test "Explorer nanosecond timestamps follow the :timestamp_nanos option" do
      df =
        Explorer.DataFrame.new(
          ts: Explorer.Series.from_list([@nanos], dtype: {:naive_datetime, :nanosecond})
        )

      # Declared as microseconds: the payload is truncated to match, because
      # Spark 4.3 refuses a nanosecond Arrow column for a microsecond type.
      assert {:ok, {:local_relation, micros, "ts TIMESTAMP_NTZ", _}} =
               SparkEx.Session.__prepare_local_data__(df)

      assert Explorer.DataFrame.dtypes(Explorer.DataFrame.load_ipc_stream!(micros))["ts"] ==
               {:naive_datetime, :microsecond}

      assert {:ok, {:local_relation, nanos, "ts TIMESTAMP_NTZ(9)", _}} =
               SparkEx.Session.__prepare_local_data__(df, timestamp_nanos: true)

      assert Explorer.DataFrame.dtypes(Explorer.DataFrame.load_ipc_stream!(nanos))["ts"] ==
               {:naive_datetime, :nanosecond}
    end
  end

  describe "reattachable stream segment deadline" do
    test "caps long and infinite timeouts, leaves short ones alone" do
      assert Client.reattach_segment_timeout(:infinity) == {600_000, true}
      assert Client.reattach_segment_timeout(3_600_000) == {600_000, true}
      assert Client.reattach_segment_timeout(600_000) == {600_000, false}
      assert Client.reattach_segment_timeout(60_000) == {60_000, false}

      assert Client.reattach_segment_timeout(:infinity, reattach_segment_timeout: 5_000) ==
               {5_000, true}

      assert Client.reattach_segment_timeout(:infinity, reattach_segment_timeout: :infinity) ==
               {:infinity, false}

      assert Client.reattach_segment_timeout(60_000, reattach_segment_timeout: nil) ==
               {60_000, false}
    end

    setup do
      on_exit(fn -> SparkEx.RetryPolicyRegistry.set_policies(%{}) end)

      SparkEx.RetryPolicyRegistry.set_policies(
        reattach: %{
          max_retries: 3,
          initial_backoff_ms: 1,
          max_backoff_ms: 1,
          backoff_multiplier: 2.0,
          max_server_retry_delay: 1,
          jitter_ms: 0,
          sleep_fun: fn _ -> :ok end
        }
      )

      session = %SparkEx.Session{
        channel: nil,
        session_id: "s43",
        server_side_session_id: "srv",
        user_id: "tester",
        client_type: "elixir/test"
      }

      %{session: session}
    end

    defp complete(id) do
      {:ok,
       %ExecutePlanResponse{
         response_id: id,
         response_type: {:result_complete, %ExecutePlanResponse.ResultComplete{}}
       }}
    end

    defp deadline, do: %RPCError{status: 4, message: "timeout when waiting for server"}

    defp run(session, opts) do
      Client.execute_plan(
        session,
        %Plan{},
        Keyword.merge([release_execute_fun: fn _ -> {:ok, nil} end], opts)
      )
    end

    test "a segment that hits the cap is resumed with ReattachExecute", %{session: session} do
      test_pid = self()

      assert {:ok, %{rows: []}} =
               run(session,
                 timeout: :infinity,
                 execute_stream_fun: fn _request, timeout ->
                   send(test_pid, {:segment_timeout, timeout})
                   {:ok, [{:error, deadline()}]}
                 end,
                 reattach_stream_fun: fn _last ->
                   send(test_pid, :reattached)
                   {:ok, [complete("done")]}
                 end
               )

      assert_received {:segment_timeout, 600_000}
      assert_received :reattached
    end

    test "a deadline on the initial handshake is resumed too", %{session: session} do
      assert {:ok, %{rows: []}} =
               run(session,
                 timeout: :infinity,
                 execute_stream_fun: fn _request, _timeout -> {:error, deadline()} end,
                 reattach_stream_fun: fn _last -> {:ok, [complete("done")]} end
               )
    end

    test "the caller's own timeout stays terminal", %{session: session} do
      test_pid = self()

      assert {:error, %Remote{grpc_status: 4}} =
               run(session,
                 timeout: 60_000,
                 execute_stream_fun: fn _request, _timeout -> {:ok, [{:error, deadline()}]} end,
                 reattach_stream_fun: fn _last ->
                   send(test_pid, :reattached)
                   {:ok, [complete("done")]}
                 end
               )

      refute_received :reattached
    end

    test "repeated deadlines are bounded by the reattach retry budget", %{session: session} do
      counter = :counters.new(1, [:atomics])

      assert {:error, {:reattach_incomplete_result, %{retries_attempted: 3}}} =
               run(session,
                 timeout: :infinity,
                 execute_stream_fun: fn _request, _timeout -> {:ok, [{:error, deadline()}]} end,
                 reattach_stream_fun: fn _last ->
                   :counters.add(counter, 1, 1)
                   {:error, %Remote{grpc_status: 4, message: "deadline"}}
                 end
               )

      assert :counters.get(counter, 1) <= 3
    end
  end

  describe "operation IDs" do
    setup do
      session = %SparkEx.Session{
        channel: nil,
        session_id: "s43",
        server_side_session_id: "srv",
        user_id: "tester",
        client_type: "elixir/test"
      }

      %{session: session}
    end

    test "a successful execution reports the ID it announced", %{session: session} do
      test_pid = self()

      assert {:ok, %{operation_id: operation_id}} =
               Client.execute_plan(session, %Plan{},
                 on_operation_id: &send(test_pid, {:operation_id, &1}),
                 execute_stream_fun: fn request, _timeout ->
                   send(test_pid, {:request_operation_id, request.operation_id})

                   {:ok,
                    [
                      {:ok,
                       %ExecutePlanResponse{
                         response_id: "r1",
                         response_type: {:result_complete, %ExecutePlanResponse.ResultComplete{}}
                       }}
                    ]}
                 end,
                 release_execute_fun: fn _ -> {:ok, nil} end
               )

      assert SparkEx.Internal.UUID.valid_uuid?(operation_id)
      assert_received {:operation_id, ^operation_id}
      assert_received {:request_operation_id, ^operation_id}
    end

    test "a failed execution carries the ID on the remote error", %{session: session} do
      test_pid = self()
      failure = %RPCError{status: 3, message: "bad plan", details: []}

      assert {:error, %Remote{operation_id: operation_id}} =
               Client.execute_plan(session, %Plan{},
                 on_operation_id: &send(test_pid, {:operation_id, &1}),
                 execute_stream_fun: fn _request, _timeout -> {:ok, [{:error, failure}]} end,
                 release_execute_fun: fn _ -> {:ok, nil} end
               )

      assert_received {:operation_id, ^operation_id}
      assert is_binary(operation_id)
    end
  end

  describe "Session.new_session/1 on a stub" do
    test "the public wrappers ask the session for start options" do
      {:ok, stub} =
        Agent.start_link(fn -> nil end)
        |> then(fn {:ok, _agent} ->
          Task.start_link(fn ->
            receive do
              {:"$gen_call", from, message} -> GenServer.reply(from, {:ok, message})
            end
          end)
        end)

      assert {:ok, :new_session_opts} = SparkEx.new_session(stub)
    end

    test "start options carry the connection settings but not the session identity" do
      state = %SparkEx.Session{
        connect_opts: %{host: "spark.test", port: 15_002, session_id: "old-session"},
        grpc_opts: [adapter_opts: [connect_timeout: 1_234]],
        user_id: "user",
        client_type: "client",
        session_id: "old-session",
        server_side_session_id: "server-side"
      }

      assert {:reply, {:ok, opts}, ^state} =
               SparkEx.Session.handle_call(:new_session_opts, {self(), make_ref()}, state)

      assert opts[:grpc_opts] == [adapter_opts: [connect_timeout: 1_234]]
      assert opts[:connect_opts] == %{host: "spark.test", port: 15_002}
      assert opts[:user_id] == "user"
      assert is_binary(opts[:session_id]) and opts[:session_id] != "old-session"
      refute Keyword.has_key?(opts, :server_side_session_id)
    end
  end

  describe "last operation ID" do
    test "a stream reports its operation ID to the session" do
      state = %SparkEx.Session{session_id: "s", last_operation_id: "previous"}

      assert {:noreply, %{last_operation_id: "next"}} =
               SparkEx.Session.handle_cast({:put_last_operation_id, "next"}, state)
    end
  end
end
