defmodule SparkEx.PipelineTest do
  use ExUnit.Case, async: true

  import SparkEx.Functions, only: [col: 1, expr: 1]

  alias Spark.Connect.{
    Command,
    ExecutePlanResponse,
    PipelineCommand,
    PipelineCommandResult,
    PipelineEvent,
    PipelineEventResult
  }

  alias SparkEx.Connect.CommandEncoder
  alias SparkEx.{DataFrame, Pipeline}
  alias SparkEx.Pipeline.Event

  defmodule FakeSession do
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

    @impl true
    def init(opts), do: {:ok, Map.new(opts)}

    @impl true
    def handle_call({:execute_command, command, _opts}, _from, state) do
      send(state.parent, {:command, command})
      {:reply, Map.get(state, :command_reply, :ok), state}
    end

    def handle_call({:execute_command_with_result, command, _opts}, _from, state) do
      send(state.parent, {:command, command})
      {:reply, state.result_reply, state}
    end

    def handle_call({:execute_command_stream, command, opts}, _from, state) do
      send(state.parent, {:stream_command, command, opts})
      {:reply, state.stream_reply, state}
    end
  end

  @graph_id "graph-1"

  defp fake_session(opts) do
    start_supervised!({FakeSession, Keyword.put(opts, :parent, self())}, id: make_ref())
  end

  defp pipeline(opts \\ []) do
    {storage, opts} = Keyword.pop(opts, :storage, "file:///tmp/storage")
    %Pipeline{session: fake_session(opts), graph_id: @graph_id, storage: storage}
  end

  defp df(plan \\ {:sql, "SELECT 1 AS id", nil}), do: %DataFrame{session: self(), plan: plan}

  # Encodes the command tuple a Pipeline function handed to the session, the
  # same way `SparkEx.Session` does, and returns the inner PipelineCommand.
  defp encode(command) do
    {%Command{command_type: {:pipeline_command, %PipelineCommand{command_type: inner}}}, _} =
      CommandEncoder.encode_command(command, 0)

    inner
  end

  defp sent_command do
    assert_receive {:command, command}
    encode(command)
  end

  defp event_response(message, seconds) do
    {:ok,
     %ExecutePlanResponse{
       response_type:
         {:pipeline_event_result,
          %PipelineEventResult{
            event: %PipelineEvent{
              message: message,
              timestamp: %Google.Protobuf.Timestamp{seconds: seconds, nanos: 5_000}
            }
          }}
     }}
  end

  describe "create/2 and drop/1" do
    test "sends CreateDataflowGraph and keeps the returned graph id" do
      result =
        {:pipeline,
         %PipelineCommandResult{
           result_type:
             {:create_dataflow_graph_result,
              %PipelineCommandResult.CreateDataflowGraphResult{dataflow_graph_id: "g-42"}}
         }}

      session = fake_session(result_reply: {:ok, result})

      assert {:ok, %Pipeline{graph_id: "g-42", storage: "file:///s", session: ^session}} =
               Pipeline.create(session,
                 default_catalog: "cat",
                 default_database: "db",
                 sql_conf: [{"spark.sql.shuffle.partitions", 4}],
                 storage: "file:///s"
               )

      assert {:create_dataflow_graph,
              %PipelineCommand.CreateDataflowGraph{
                default_catalog: "cat",
                default_database: "db",
                sql_conf: %{"spark.sql.shuffle.partitions" => "4"}
              }} = sent_command()
    end

    test "leaves the defaults unset so the server falls back to the session" do
      session = fake_session(result_reply: {:error, :boom})
      assert {:error, :boom} = Pipeline.create(session)

      assert {:create_dataflow_graph,
              %PipelineCommand.CreateDataflowGraph{
                default_catalog: nil,
                default_database: nil,
                sql_conf: conf
              }} = sent_command()

      assert conf == %{}
    end

    test "rejects an unexpected result and unknown options" do
      session = fake_session(result_reply: {:ok, nil})
      assert {:error, {:unexpected_pipeline_result, nil}} = Pipeline.create(session)

      assert_raise ArgumentError, ~r/unknown option/, fn ->
        Pipeline.create(session, catalog: "x")
      end
    end

    test "drop sends DropDataflowGraph" do
      assert :ok = Pipeline.drop(pipeline())

      assert {:drop_dataflow_graph,
              %PipelineCommand.DropDataflowGraph{dataflow_graph_id: @graph_id}} = sent_command()
    end
  end

  describe "outputs" do
    test "streaming_table without a query defines only the table" do
      assert :ok =
               Pipeline.streaming_table(pipeline(), "db.events",
                 comment: "raw events",
                 table_properties: %{"quality" => :bronze},
                 partition_cols: ["day"],
                 cluster_by: ["id"],
                 schema: "id BIGINT, day DATE",
                 format: "parquet"
               )

      assert {:define_output, output} = sent_command()

      assert %PipelineCommand.DefineOutput{
               dataflow_graph_id: @graph_id,
               output_name: "db.events",
               output_type: :TABLE,
               comment: "raw events",
               details: {:table_details, details}
             } = output

      assert %PipelineCommand.DefineOutput.TableDetails{
               table_properties: %{"quality" => "bronze"},
               partition_cols: ["day"],
               clustering_columns: ["id"],
               format: "parquet",
               schema: {:schema_string, "id BIGINT, day DATE"}
             } = details

      refute_receive {:command, _}
    end

    test "streaming_table with a query also defines a flow named like the table" do
      assert :ok =
               Pipeline.streaming_table(pipeline(), "events",
                 query: df(),
                 spark_conf: %{"spark.sql.ansi.enabled" => true}
               )

      assert {:define_output, %PipelineCommand.DefineOutput{output_type: :TABLE}} =
               sent_command()

      assert {:define_flow, flow} = sent_command()

      assert %PipelineCommand.DefineFlow{
               dataflow_graph_id: @graph_id,
               flow_name: "events",
               target_dataset_name: "events",
               sql_conf: %{"spark.sql.ansi.enabled" => "true"},
               once: nil,
               client_id: nil,
               details:
                 {:relation_flow_details,
                  %PipelineCommand.DefineFlow.WriteRelationFlowDetails{
                    relation: %Spark.Connect.Relation{
                      rel_type: {:sql, %{query: "SELECT 1 AS id"}}
                    }
                  }}
             } = flow
    end

    test "streaming_table validates its options" do
      p = pipeline()

      assert_raise ArgumentError, ~r/:query must be a SparkEx.DataFrame/, fn ->
        Pipeline.streaming_table(p, "t", query: "SELECT 1")
      end

      assert_raise ArgumentError, ~r/:spark_conf applies to the :query flow/, fn ->
        Pipeline.streaming_table(p, "t", spark_conf: %{})
      end

      assert_raise ArgumentError, ~r/:partition_cols must be a list of strings/, fn ->
        Pipeline.streaming_table(p, "t", partition_cols: [:day])
      end

      assert_raise ArgumentError, ~r/:schema must be/, fn ->
        Pipeline.streaming_table(p, "t", schema: 1)
      end

      refute_receive {:command, _}
    end

    test "materialized_view encodes a struct schema as a DataType" do
      schema = SparkEx.Types.struct_type([SparkEx.Types.struct_field("id", :long)])
      assert :ok = Pipeline.materialized_view(pipeline(), "mv", df(), schema: schema)

      assert {:define_output,
              %PipelineCommand.DefineOutput{
                output_type: :MATERIALIZED_VIEW,
                comment: nil,
                details:
                  {:table_details,
                   %PipelineCommand.DefineOutput.TableDetails{
                     format: nil,
                     schema:
                       {:schema_data_type,
                        %Spark.Connect.DataType{kind: {:struct, %{fields: [%{name: "id"}]}}}}
                   }}
              }} = sent_command()

      assert {:define_flow,
              %PipelineCommand.DefineFlow{flow_name: "mv", target_dataset_name: "mv"}} =
               sent_command()
    end

    test "a failed output definition does not define the flow" do
      p = pipeline(command_reply: {:error, :nope})
      assert {:error, :nope} = Pipeline.materialized_view(p, "mv", df())
      assert {:define_output, _} = sent_command()
      refute_receive {:command, _}
    end

    test "temporary_view sends no table details" do
      assert :ok = Pipeline.temporary_view(pipeline(), "tv", df(), comment: "scratch")

      assert {:define_output,
              %PipelineCommand.DefineOutput{
                output_name: "tv",
                output_type: :TEMPORARY_VIEW,
                comment: "scratch",
                details: nil
              }} = sent_command()

      assert {:define_flow, %PipelineCommand.DefineFlow{flow_name: "tv"}} = sent_command()
    end

    test "sink sends format and options" do
      assert :ok =
               Pipeline.sink(pipeline(), "out", "kafka", options: [topic: "t", retries: 3])

      assert {:define_output,
              %PipelineCommand.DefineOutput{
                output_name: "out",
                output_type: :SINK,
                details:
                  {:sink_details,
                   %PipelineCommand.DefineOutput.SinkDetails{
                     format: "kafka",
                     options: %{"topic" => "t", "retries" => "3"}
                   }}
              }} = sent_command()
    end
  end

  describe "append_flow/4" do
    test "defaults the flow name to the target" do
      assert :ok = Pipeline.append_flow(pipeline(), "events", df())

      assert {:define_flow,
              %PipelineCommand.DefineFlow{
                flow_name: "events",
                target_dataset_name: "events",
                details: {:relation_flow_details, _}
              }} = sent_command()
    end

    test "uses an explicit name and conf" do
      assert :ok =
               Pipeline.append_flow(pipeline(), "events", df(),
                 name: "backfill",
                 spark_conf: %{"a" => "b"}
               )

      assert {:define_flow,
              %PipelineCommand.DefineFlow{
                flow_name: "backfill",
                target_dataset_name: "events",
                sql_conf: %{"a" => "b"}
              }} = sent_command()
    end
  end

  describe "auto_cdc_flow/4" do
    defp attribute_names(expressions) do
      Enum.map(expressions, fn %Spark.Connect.Expression{
                                 expr_type: {:unresolved_attribute, %{unparsed_identifier: name}}
                               } ->
        name
      end)
    end

    test "encodes an SCD type 1 flow" do
      assert :ok =
               Pipeline.auto_cdc_flow(pipeline(), "customers", "customers_cdc",
                 keys: ["id", col("region")],
                 sequence_by: "ts",
                 apply_as_deletes: "op = 'DELETE'",
                 except_column_list: ["op"],
                 stored_as_scd_type: 1,
                 spark_conf: %{"k" => "v"}
               )

      assert {:define_flow, flow} = sent_command()

      assert %PipelineCommand.DefineFlow{
               flow_name: "customers",
               target_dataset_name: "customers",
               sql_conf: %{"k" => "v"},
               details: {:auto_cdc_flow_details, details}
             } = flow

      assert %PipelineCommand.DefineFlow.AutoCdcFlowDetails{
               source: "customers_cdc",
               stored_as_scd_type: :SCD_TYPE_1,
               column_list: [],
               track_history_column_list: [],
               track_history_except_column_list: [],
               apply_as_truncates: nil,
               ignore_null_updates_column_list: [],
               ignore_null_updates_except_column_list: []
             } = details

      assert attribute_names(details.keys) == ["id", "region"]
      assert attribute_names(details.except_column_list) == ["op"]

      assert {:expression_string, %{expression: "ts"}} = details.sequence_by.expr_type

      assert {:expression_string, %{expression: "op = 'DELETE'"}} =
               details.apply_as_deletes.expr_type
    end

    test "encodes an SCD type 2 flow with tracked history columns" do
      assert :ok =
               Pipeline.auto_cdc_flow(pipeline(), "customers", "customers_cdc",
                 keys: ["id"],
                 sequence_by: col("ts"),
                 column_list: ["id", "name", "ts"],
                 stored_as_scd_type: 2,
                 track_history_column_list: ["name"],
                 name: "customers_history"
               )

      assert {:define_flow,
              %PipelineCommand.DefineFlow{
                flow_name: "customers_history",
                target_dataset_name: "customers",
                details: {:auto_cdc_flow_details, details}
              }} = sent_command()

      assert details.stored_as_scd_type == :SCD_TYPE_2
      assert details.apply_as_deletes == nil
      assert attribute_names([details.sequence_by]) == ["ts"]
      assert attribute_names(details.column_list) == ["id", "name", "ts"]
      assert attribute_names(details.track_history_column_list) == ["name"]
      assert details.track_history_except_column_list == []
    end

    test "encodes track_history_except_column_list and the string SCD type" do
      assert :ok =
               Pipeline.auto_cdc_flow(pipeline(), "t", "s",
                 keys: ["id"],
                 sequence_by: "ts",
                 stored_as_scd_type: "2",
                 track_history_except_column_list: [col("updated_at")]
               )

      assert {:define_flow, %{details: {:auto_cdc_flow_details, details}}} = sent_command()
      assert details.stored_as_scd_type == :SCD_TYPE_2
      assert attribute_names(details.track_history_except_column_list) == ["updated_at"]
      assert details.track_history_column_list == []
    end

    test "leaves the SCD type unspecified by default" do
      assert :ok = Pipeline.auto_cdc_flow(pipeline(), "t", "s", keys: ["id"], sequence_by: "ts")
      assert {:define_flow, %{details: {:auto_cdc_flow_details, details}}} = sent_command()
      assert details.stored_as_scd_type == :SCD_TYPE_UNSPECIFIED
    end

    test "the SCD type 2 fields survive a wire round trip" do
      assert :ok =
               Pipeline.auto_cdc_flow(pipeline(), "t", "s",
                 keys: ["id"],
                 sequence_by: "ts",
                 stored_as_scd_type: 2,
                 track_history_column_list: ["name"]
               )

      assert_receive {:command, command}
      {proto, _} = CommandEncoder.encode_command(command, 0)

      assert %Command{
               command_type:
                 {:pipeline_command,
                  %PipelineCommand{
                    command_type: {:define_flow, %{details: {:auto_cdc_flow_details, details}}}
                  }}
             } = proto |> Command.encode() |> Command.decode()

      assert details.stored_as_scd_type == :SCD_TYPE_2
      assert attribute_names(details.track_history_column_list) == ["name"]
    end

    test "validates its arguments before sending anything" do
      p = pipeline()
      base = [keys: ["id"], sequence_by: "ts"]

      assert_raise ArgumentError, ~r/:keys must name at least one column/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", sequence_by: "ts")
      end

      assert_raise ArgumentError, ~r/:sequence_by is required/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", keys: ["id"])
      end

      assert_raise ArgumentError, ~r/:keys entries must be column names/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", keys: [:id], sequence_by: "ts")
      end

      assert_raise ArgumentError, ~r/:sequence_by must be a SQL expression string/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", keys: ["id"], sequence_by: 1)
      end

      assert_raise ArgumentError, ~r/:stored_as_scd_type must be 1 or 2/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", base ++ [stored_as_scd_type: 3])
      end

      assert_raise ArgumentError, ~r/:column_list and :except_column_list cannot be set/, fn ->
        Pipeline.auto_cdc_flow(
          p,
          "t",
          "s",
          base ++ [column_list: ["a"], except_column_list: ["b"]]
        )
      end

      assert_raise ArgumentError, ~r/require stored_as_scd_type: 2/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", base ++ [track_history_column_list: ["a"]])
      end

      assert_raise ArgumentError, ~r/require stored_as_scd_type: 2/, fn ->
        Pipeline.auto_cdc_flow(
          p,
          "t",
          "s",
          base ++ [stored_as_scd_type: 1, track_history_except_column_list: ["a"]]
        )
      end

      assert_raise ArgumentError, ~r/cannot be set together/, fn ->
        Pipeline.auto_cdc_flow(
          p,
          "t",
          "s",
          base ++
            [
              stored_as_scd_type: 2,
              track_history_column_list: ["a"],
              track_history_except_column_list: ["b"]
            ]
        )
      end

      assert_raise ArgumentError, ~r/unknown option/, fn ->
        Pipeline.auto_cdc_flow(p, "t", "s", base ++ [apply_as_truncates: "x"])
      end

      refute_receive {:command, _}
    end

    test "empty include and except lists are treated as unset" do
      assert :ok =
               Pipeline.auto_cdc_flow(pipeline(), "t", "s",
                 keys: ["id"],
                 sequence_by: expr("ts"),
                 column_list: [],
                 except_column_list: ["op"],
                 track_history_column_list: []
               )

      assert {:define_flow, %{details: {:auto_cdc_flow_details, details}}} = sent_command()
      assert details.column_list == []
      assert attribute_names(details.except_column_list) == ["op"]
    end
  end

  describe "sql/3 and sql_file/2" do
    test "sends the text with a placeholder path" do
      assert :ok = Pipeline.sql(pipeline(), "CREATE MATERIALIZED VIEW a AS SELECT 1")

      assert {:define_sql_graph_elements,
              %PipelineCommand.DefineSqlGraphElements{
                dataflow_graph_id: @graph_id,
                sql_text: "CREATE MATERIALIZED VIEW a AS SELECT 1",
                sql_file_path: "<inline>.sql"
              }} = sent_command()
    end

    @tag :tmp_dir
    test "sql_file reads the file on the client", %{tmp_dir: tmp_dir} do
      path = Path.join(tmp_dir, "defs.sql")
      File.write!(path, "CREATE MATERIALIZED VIEW b AS SELECT 2")

      assert :ok = Pipeline.sql_file(pipeline(), path)

      assert {:define_sql_graph_elements,
              %PipelineCommand.DefineSqlGraphElements{
                sql_text: "CREATE MATERIALIZED VIEW b AS SELECT 2",
                sql_file_path: ^path
              }} = sent_command()
    end

    @tag :tmp_dir
    test "sql_file reports a missing file without calling the server", %{tmp_dir: tmp_dir} do
      path = Path.join(tmp_dir, "missing.sql")
      assert {:error, {:file_error, ^path, :enoent}} = Pipeline.sql_file(pipeline(), path)
      refute_receive {:command, _}
    end
  end

  describe "runs" do
    defp run_pipeline(responses, opts \\ []) do
      pipeline([stream_reply: {:ok, responses}] ++ opts)
    end

    defp sent_start_run do
      assert_receive {:stream_command, command, call_opts}
      assert {:start_run, %PipelineCommand.StartRun{} = start_run} = encode(command)
      {start_run, call_opts}
    end

    test "run collects events in order and skips other responses" do
      responses = [
        {:ok,
         %ExecutePlanResponse{response_type: {:pipeline_command_result, %PipelineCommandResult{}}}},
        event_response("Flow a is QUEUED.", 1_700_000_000),
        {:ok, %ExecutePlanResponse{response_type: {:result_complete, %{}}}},
        event_response("Run is COMPLETED.", 1_700_000_001)
      ]

      test_pid = self()

      assert {:ok, events} =
               Pipeline.run(run_pipeline(responses),
                 on_event: &send(test_pid, {:event, &1.message})
               )

      assert [
               %Event{
                 message: "Flow a is QUEUED.",
                 timestamp: ~U[2023-11-14 22:13:20.000005Z]
               },
               %Event{message: "Run is COMPLETED."}
             ] = events

      assert_received {:event, "Flow a is QUEUED."}
      assert_received {:event, "Run is COMPLETED."}

      assert {%PipelineCommand.StartRun{
                dataflow_graph_id: @graph_id,
                dry: false,
                full_refresh_all: false,
                full_refresh_selection: [],
                refresh_selection: [],
                storage: "file:///tmp/storage"
              }, []} = sent_start_run()
    end

    test "run encodes dry runs, selections, storage and the timeout" do
      assert {:ok, []} =
               Pipeline.run(run_pipeline([]),
                 dry: true,
                 full_refresh: ["a"],
                 refresh: ["b", "c"],
                 storage: "file:///other",
                 timeout: 5_000
               )

      assert {%PipelineCommand.StartRun{
                dry: true,
                full_refresh_all: false,
                full_refresh_selection: ["a"],
                refresh_selection: ["b", "c"],
                storage: "file:///other"
              }, [timeout: 5_000]} = sent_start_run()
    end

    test "run encodes a full refresh of everything" do
      assert {:ok, []} = Pipeline.run(run_pipeline([]), full_refresh_all: true)
      assert {%PipelineCommand.StartRun{full_refresh_all: true}, _} = sent_start_run()
    end

    test "run returns the error that ends the stream" do
      responses = [event_response("Flow a is QUEUED.", 1), {:error, :run_failed}]
      assert {:error, :run_failed} = Pipeline.run(run_pipeline(responses))
    end

    test "run returns the error when the run cannot start" do
      assert {:error, :unavailable} =
               Pipeline.run(pipeline(stream_reply: {:error, :unavailable}))
    end

    test "stream_run is lazy and yields tagged events and errors" do
      responses = [event_response("one", 1), {:error, :run_failed}]
      assert {:ok, stream} = Pipeline.stream_run(run_pipeline(responses))

      assert [{:ok, %Event{message: "one"}}, {:error, :run_failed}] = Enum.to_list(stream)
    end

    test "an event without a timestamp decodes to nil" do
      response =
        {:ok,
         %ExecutePlanResponse{
           response_type:
             {:pipeline_event_result, %PipelineEventResult{event: %PipelineEvent{message: "m"}}}
         }}

      assert {:ok, [%Event{message: "m", timestamp: nil}]} =
               Pipeline.run(run_pipeline([response]))
    end

    test "validates run options before starting" do
      assert_raise ArgumentError, ~r/needs a storage location/, fn ->
        Pipeline.run(run_pipeline([], storage: nil))
      end

      p = run_pipeline([])

      assert_raise ArgumentError, ~r/:full_refresh_all cannot be combined/, fn ->
        Pipeline.run(p, full_refresh_all: true, refresh: ["a"])
      end

      assert_raise ArgumentError, ~r/both :refresh and :full_refresh: \["a"\]/, fn ->
        Pipeline.run(p, full_refresh: ["a", "b"], refresh: ["a"])
      end

      assert_raise ArgumentError, ~r/:dry must be a boolean/, fn ->
        Pipeline.run(p, dry: "yes")
      end

      assert_raise ArgumentError, ~r/:on_event must be a 1-arity function/, fn ->
        Pipeline.run(p, on_event: :nope)
      end

      assert_raise ArgumentError, ~r/unknown option/, fn ->
        Pipeline.stream_run(p, on_event: fn _ -> :ok end)
      end

      refute_receive {:stream_command, _, _}
    end
  end

  describe "command encoder" do
    # Called through apply/3: these tuples are deliberately outside the
    # encoder's clauses, which the compiler would otherwise flag statically.
    defp encode_dynamic(command, counter) do
      apply(CommandEncoder, :encode_command, [command, counter])
    end

    test "rejects unknown pipeline commands, output types and schemas" do
      assert_raise ArgumentError, ~r/unsupported pipeline command/, fn ->
        encode_dynamic({:pipeline, {:execute_output_flows, "g"}}, 0)
      end

      assert_raise ArgumentError, ~r/invalid pipeline output type/, fn ->
        encode_dynamic({:pipeline, {:define_output, "g", "n", :index, []}}, 0)
      end

      assert_raise ArgumentError, ~r/invalid pipeline table schema/, fn ->
        encode_dynamic(
          {:pipeline, {:define_output, "g", "n", :table, [schema: 1]}},
          0
        )
      end

      assert_raise ArgumentError, ~r/stored_as_scd_type must be 1 or 2/, fn ->
        encode_dynamic(
          {:pipeline,
           {:define_flow, "g", "f", "t",
            {:auto_cdc, "s", [keys: [], sequence_by: {:col, "ts"}, stored_as_scd_type: 3]}, []}},
          0
        )
      end
    end

    test "passes a DataType proto schema through unchanged" do
      data_type = SparkEx.Types.to_proto(SparkEx.Types.struct_type([]))

      assert {:define_output,
              %{details: {:table_details, %{schema: {:schema_data_type, ^data_type}}}}} =
               encode({:pipeline, {:define_output, "g", "n", :table, [schema: data_type]}})
    end
  end
end
