defmodule SparkEx.Integration.PipelineTest do
  use ExUnit.Case

  @moduletag :integration
  @moduletag min_spark: "4.1"
  @moduletag timeout: 180_000

  import SparkEx.Functions, only: [col: 1, expr: 1]

  alias SparkEx.{DataFrame, Pipeline, Reader, Session, StreamReader}
  alias SparkEx.Pipeline.Event

  setup do
    {:ok, session} = SparkEx.connect(url: System.fetch_env!("SPARK_REMOTE"))
    Process.unlink(session)

    database = "sdp_#{System.unique_integer([:positive])}"
    storage_dir = Path.join(System.tmp_dir!(), "spark_ex_#{database}")
    assert {:ok, _} = session |> SparkEx.sql("CREATE DATABASE #{database}") |> DataFrame.collect()

    on_exit(fn ->
      if Process.alive?(session) do
        session
        |> SparkEx.sql("DROP DATABASE IF EXISTS #{database} CASCADE")
        |> DataFrame.collect()

        Session.stop(session)
      end

      File.rm_rf(storage_dir)
    end)

    %{session: session, database: database, storage: "file://" <> storage_dir}
  end

  defp create!(%{session: session, database: database, storage: storage}) do
    assert {:ok, %Pipeline{graph_id: graph_id} = pipeline} =
             Pipeline.create(session, default_database: database, storage: storage)

    assert graph_id != ""
    pipeline
  end

  defp rows(session, query) do
    assert {:ok, rows} = session |> SparkEx.sql(query) |> DataFrame.collect()
    rows
  end

  defp stream_table(session, name), do: session |> StreamReader.new() |> StreamReader.table(name)

  # numbers (MV) -> evens (MV) -> total (SQL MV); numbers -> ids (streaming table)
  defp define_basic_graph(pipeline, session) do
    assert :ok = Pipeline.materialized_view(pipeline, "numbers", SparkEx.range(session, 10))

    evens = session |> Reader.table("numbers") |> DataFrame.filter(expr("id % 2 = 0"))

    assert :ok =
             Pipeline.materialized_view(pipeline, "evens", evens,
               comment: "even ids",
               table_properties: %{"owner" => "spark_ex"}
             )

    assert :ok =
             Pipeline.sql(
               pipeline,
               "CREATE MATERIALIZED VIEW total AS SELECT count(*) AS n FROM evens"
             )

    assert :ok =
             Pipeline.streaming_table(pipeline, "ids",
               query: session |> stream_table("numbers") |> DataFrame.select([col("id")])
             )
  end

  test "dry run validates the graph without writing anything", ctx do
    pipeline = create!(ctx)
    define_basic_graph(pipeline, ctx.session)

    assert {:ok, events} = Pipeline.run(pipeline, dry: true)
    assert [%Event{message: "Run is COMPLETED.", timestamp: %DateTime{}}] = events

    assert rows(ctx.session, "SHOW TABLES IN #{ctx.database}") == []
    assert :ok = Pipeline.drop(pipeline)
  end

  test "a run materializes tables, views, streaming tables, append flows and sinks", ctx do
    %{session: session, database: database} = ctx
    pipeline = create!(ctx)
    define_basic_graph(pipeline, session)

    scratch = session |> Reader.table("evens") |> DataFrame.select([expr("id * 10 AS tens")])
    assert :ok = Pipeline.temporary_view(pipeline, "scratch", scratch)

    assert :ok =
             Pipeline.materialized_view(pipeline, "tens", Reader.table(session, "scratch"),
               schema: "tens BIGINT"
             )

    assert :ok = Pipeline.streaming_table(pipeline, "copies", comment: "fed by an append flow")

    assert :ok =
             Pipeline.append_flow(pipeline, "copies", stream_table(session, "ids"),
               name: "copy_ids"
             )

    assert :ok = Pipeline.sink(pipeline, "discard", "noop")

    assert :ok =
             Pipeline.append_flow(pipeline, "discard", stream_table(session, "ids"),
               name: "discard_ids"
             )

    test_pid = self()
    assert {:ok, events} = Pipeline.run(pipeline, on_event: &send(test_pid, {:event, &1}))

    messages = Enum.map(events, & &1.message)
    assert List.last(messages) == "Run is COMPLETED."
    assert "Flow spark_catalog.#{database}.total has COMPLETED." in messages
    assert "Flow spark_catalog.#{database}.copy_ids has COMPLETED." in messages
    assert "Flow discard_ids has COMPLETED." in messages
    assert Enum.all?(events, &match?(%Event{timestamp: %DateTime{}}, &1))

    first = hd(events)
    assert_received {:event, ^first}

    assert rows(session, "SELECT n FROM #{database}.total") == [%{"n" => 5}]
    assert rows(session, "SELECT count(*) AS c FROM #{database}.ids") == [%{"c" => 10}]
    assert rows(session, "SELECT count(*) AS c FROM #{database}.copies") == [%{"c" => 10}]

    assert rows(session, "SELECT tens FROM #{database}.tens ORDER BY tens") ==
             for(n <- [0, 20, 40, 60, 80], do: %{"tens" => n})

    tables = session |> rows("SHOW TABLES IN #{database}") |> Enum.map(& &1["tableName"])
    assert Enum.sort(tables) == ~w(copies evens ids numbers tens total)

    assert :ok = Pipeline.drop(pipeline)
  end

  test "refresh selections limit which flows run", ctx do
    pipeline = create!(ctx)
    define_basic_graph(pipeline, ctx.session)
    assert {:ok, _} = Pipeline.run(pipeline)
    assert :ok = Pipeline.drop(pipeline)

    pipeline = create!(ctx)
    define_basic_graph(pipeline, ctx.session)
    assert {:ok, events} = Pipeline.run(pipeline, full_refresh: ["ids"], refresh: ["total"])

    messages = Enum.map(events, & &1.message)
    prefix = "spark_catalog.#{ctx.database}"
    assert "Flow #{prefix}.ids has COMPLETED." in messages
    assert "Flow #{prefix}.total has COMPLETED." in messages
    assert "Flow '#{prefix}.evens' is EXCLUDED." in messages
    assert "Flow '#{prefix}.numbers' is EXCLUDED." in messages

    # The full refresh reset the streaming table instead of appending to it.
    assert rows(ctx.session, "SELECT count(*) AS c FROM #{ctx.database}.ids") == [%{"c" => 10}]
  end

  test "stream_run yields events lazily and ends with the run's error", ctx do
    pipeline = create!(ctx)

    assert :ok =
             Pipeline.materialized_view(
               pipeline,
               "broken",
               SparkEx.sql(ctx.session, "SELECT * FROM sdp_missing_source")
             )

    assert {:ok, stream} = Pipeline.stream_run(pipeline)
    results = Enum.to_list(stream)

    assert {:ok, %Event{message: "Failed to resolve flow: " <> _}} = hd(results)
    assert {:error, %SparkEx.Error.Remote{message: message}} = List.last(results)
    assert message =~ "Failed to resolve flows in the pipeline"

    assert {:error, %SparkEx.Error.Remote{}} = Pipeline.run(create!(ctx) |> tap(&broken/1))
  end

  defp broken(pipeline) do
    :ok = Pipeline.sql(pipeline, "CREATE MATERIALIZED VIEW broken AS SELECT * FROM sdp_missing")
  end

  test "server-side errors surface at the definition and for dropped graphs", ctx do
    pipeline = create!(ctx)

    assert {:error, %SparkEx.Error.Remote{}} =
             Pipeline.sql(pipeline, "CREATE TABLE not_a_pipeline_statement (id INT)")

    assert {:error, %SparkEx.Error.Remote{error_class: "MULTIPART_FLOW_NAME_NOT_SUPPORTED"}} =
             Pipeline.append_flow(pipeline, "t", SparkEx.range(ctx.session, 1), name: "a.b")

    assert :ok = Pipeline.drop(pipeline)

    assert {:error, %SparkEx.Error.Remote{error_class: "DATAFLOW_GRAPH_NOT_FOUND"}} =
             Pipeline.run(pipeline, dry: true)

    assert {:error, %SparkEx.Error.Remote{error_class: "DATAFLOW_GRAPH_NOT_FOUND"}} =
             Pipeline.streaming_table(pipeline, "late")
  end

  test "a graph can be started only once", ctx do
    pipeline = create!(ctx)
    assert :ok = Pipeline.materialized_view(pipeline, "one", SparkEx.range(ctx.session, 1))
    assert {:ok, _} = Pipeline.run(pipeline, dry: true)
    assert {:error, %SparkEx.Error.Remote{message: message}} = Pipeline.run(pipeline, dry: true)
    assert message =~ "already exists"
  end

  describe "Auto CDC" do
    # The change feed: one row per id, read as a stream by the Auto CDC flow.
    defp define_cdc_source(pipeline, session) do
      changes =
        SparkEx.sql(
          session,
          "SELECT id, concat('name_', id) AS name, id AS seq, 'UPSERT' AS op FROM range(4)"
        )

      assert :ok = Pipeline.materialized_view(pipeline, "changes", changes)
      assert :ok = Pipeline.streaming_table(pipeline, "customers")
    end

    @tag min_spark: "4.2"
    test "an SCD type 1 flow is accepted and validated by a dry run", ctx do
      pipeline = create!(ctx)
      define_cdc_source(pipeline, ctx.session)

      assert :ok =
               Pipeline.auto_cdc_flow(pipeline, "customers", "changes",
                 keys: ["id"],
                 sequence_by: col("seq"),
                 apply_as_deletes: "op = 'DELETE'",
                 except_column_list: ["op"],
                 stored_as_scd_type: 1
               )

      assert {:ok, [%Event{message: "Run is COMPLETED."}]} = Pipeline.run(pipeline, dry: true)
    end

    @tag min_spark: "4.2"
    test "a real run reaches the target and needs a row-level-operations table", ctx do
      pipeline = create!(ctx)
      define_cdc_source(pipeline, ctx.session)

      assert :ok =
               Pipeline.auto_cdc_flow(pipeline, "customers", "changes",
                 keys: ["id"],
                 sequence_by: "seq"
               )

      # The built-in session catalog has no MERGE support, so the flow is
      # rejected only once the server has planned it against the target.
      assert {:error, %SparkEx.Error.Remote{message: message}} = Pipeline.run(pipeline)
      assert message =~ "AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE"
    end

    @tag min_spark: "4.3"
    test "an SCD type 2 flow with tracked history columns is accepted by a dry run", ctx do
      pipeline = create!(ctx)
      define_cdc_source(pipeline, ctx.session)

      assert :ok =
               Pipeline.auto_cdc_flow(pipeline, "customers", "changes",
                 keys: ["id"],
                 sequence_by: "seq",
                 column_list: ["id", "name", "seq"],
                 stored_as_scd_type: 2,
                 track_history_column_list: ["name"],
                 name: "customers_history"
               )

      assert {:ok, [%Event{message: "Run is COMPLETED."}]} = Pipeline.run(pipeline, dry: true)
    end

    @tag min_spark: "4.3"
    test "the server resolves SCD type 2 history columns against the source", ctx do
      pipeline = create!(ctx)
      define_cdc_source(pipeline, ctx.session)

      assert :ok =
               Pipeline.auto_cdc_flow(pipeline, "customers", "changes",
                 keys: ["id"],
                 sequence_by: "seq",
                 stored_as_scd_type: 2,
                 track_history_except_column_list: ["no_such_column"]
               )

      assert {:error, %SparkEx.Error.Remote{message: message}} = Pipeline.run(pipeline, dry: true)
      assert message =~ "AUTOCDC_COLUMNS_NOT_FOUND_IN_SCHEMA"
    end
  end
end
