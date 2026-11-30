defmodule SparkEx.Connect.CommandEncoder do
  @moduledoc false

  alias Spark.Connect.{
    Command,
    CommonInlineUserDefinedFunction,
    CommonInlineUserDefinedTableFunction,
    CreateDataFrameViewCommand,
    CheckpointCommand,
    Expression,
    JavaUDF,
    MergeAction,
    MergeIntoTableCommand,
    PipelineCommand,
    Plan,
    PythonUDTF,
    RemoveCachedRemoteRelationCommand,
    StreamingQueryCommand,
    StreamingQueryInstanceId,
    StreamingQueryListenerBusCommand,
    StreamingQueryManagerCommand,
    WriteOperation,
    WriteOperationV2,
    WriteStreamOperationStart
  }

  alias SparkEx.Connect.PlanEncoder

  @doc """
  Encodes a command tuple into a `Spark.Connect.Plan` with `{:command, ...}` op_type.

  Returns `{plan, new_counter}`.
  """
  @spec encode(term(), non_neg_integer()) :: {Plan.t(), non_neg_integer()}
  def encode(command_tuple, counter) do
    {command, counter} = encode_command(command_tuple, counter)
    {%Plan{op_type: {:command, command}}, counter}
  end

  @doc """
  Encodes a command tuple into a `Spark.Connect.Command` proto.

  Returns `{command, new_counter}`.
  """
  @spec encode_command(term(), non_neg_integer()) :: {Command.t(), non_neg_integer()}

  # --- CreateDataFrameView ---

  def encode_command({:create_dataframe_view, df_plan, name, is_global, replace}, counter) do
    {relation, counter} = PlanEncoder.encode_relation(df_plan, counter)

    command = %Command{
      command_type:
        {:create_dataframe_view,
         %CreateDataFrameViewCommand{
           input: relation,
           name: name,
           is_global: is_global,
           replace: replace
         }}
    }

    {command, counter}
  end

  # --- WriteOperation (V1) ---

  def encode_command({:write_operation, df_plan, write_opts}, counter) do
    {relation, counter} = PlanEncoder.encode_relation(df_plan, counter)

    save_type = encode_save_type(write_opts)
    mode = encode_save_mode(Keyword.get(write_opts, :mode, nil))
    source = Keyword.get(write_opts, :format, nil)
    options = write_opts |> Keyword.get(:options, %{}) |> stringify_options()
    sort_column_names = Keyword.get(write_opts, :sort_by, [])
    partitioning_columns = Keyword.get(write_opts, :partition_by, [])
    clustering_columns = Keyword.get(write_opts, :cluster_by, [])
    bucket_by = encode_bucket_by(write_opts)
    with_schema_evolution = Keyword.get(write_opts, :with_schema_evolution, false)

    write_op = %WriteOperation{
      input: relation,
      source: source,
      mode: mode,
      sort_column_names: sort_column_names,
      partitioning_columns: partitioning_columns,
      bucket_by: bucket_by,
      options: options,
      clustering_columns: clustering_columns,
      with_schema_evolution: with_schema_evolution
    }

    write_op = apply_save_type(write_op, save_type)

    command = %Command{command_type: {:write_operation, write_op}}
    {command, counter}
  end

  # --- WriteOperationV2 ---

  def encode_command({:write_operation_v2, df_plan, table_name, v2_opts}, counter) do
    {relation, counter} = PlanEncoder.encode_relation(df_plan, counter)

    mode = encode_v2_mode(Keyword.get(v2_opts, :mode, :create))
    provider = Keyword.get(v2_opts, :provider, nil)
    options = v2_opts |> Keyword.get(:options, %{}) |> stringify_options()
    table_properties = v2_opts |> Keyword.get(:table_properties, %{}) |> stringify_options()
    clustering_columns = Keyword.get(v2_opts, :cluster_by, [])
    with_schema_evolution = Keyword.get(v2_opts, :with_schema_evolution, false)

    # Command-level expressions are NOT routed through `rewrite_plan/4` —
    # they don't belong to the plan tree. With stable plan_ids assigned at
    # DataFrame construction, expressions captured via `DataFrame.col/2`
    # carry `{:col, name, {:plan_id, id, _}}` (the same id the encoded input
    # relation receives), and `encode_expression/1` handles those wrappers
    # plus the integer / unbound / `%Column{}` forms directly. Raw integer
    # plan_ids (e.g. `{:col, name, 999}`) are passed through verbatim — there
    # is no remap pass here; if a caller constructs one manually it must
    # already match the input's stable id.
    partitioning_columns =
      v2_opts
      |> Keyword.get(:partitioned_by, [])
      |> Enum.map(&PlanEncoder.encode_expression/1)

    overwrite_condition =
      case {Keyword.get(v2_opts, :mode, :create), Keyword.get(v2_opts, :overwrite_condition, nil)} do
        {:overwrite, nil} ->
          nil

        {:overwrite, expr} ->
          PlanEncoder.encode_expression(expr)

        {_other_mode, _} ->
          nil
      end

    write_v2 = %WriteOperationV2{
      input: relation,
      table_name: table_name,
      provider: provider,
      partitioning_columns: partitioning_columns,
      options: options,
      table_properties: table_properties,
      mode: mode,
      overwrite_condition: overwrite_condition,
      clustering_columns: clustering_columns,
      with_schema_evolution: with_schema_evolution
    }

    command = %Command{command_type: {:write_operation_v2, write_v2}}
    {command, counter}
  end

  # --- MergeIntoTableCommand ---

  def encode_command(
        {:merge_into_table, source_plan, target_table, condition_expr, match_actions,
         not_matched_actions, not_matched_by_source_actions, schema_evolution},
        counter
      ) do
    {source_relation, counter} = PlanEncoder.encode_relation(source_plan, counter)
    source_plan_id = source_relation.common.plan_id
    rewritten_condition = rewrite_merge_expr(condition_expr, source_plan, source_plan_id)
    merge_condition = PlanEncoder.encode_expression(rewritten_condition)

    command = %Command{
      command_type:
        {:merge_into_table_command,
         %MergeIntoTableCommand{
           target_table_name: target_table,
           source_table_plan: source_relation,
           merge_condition: merge_condition,
           match_actions:
             Enum.map(match_actions, &encode_merge_action(&1, source_plan, source_plan_id)),
           not_matched_actions:
             Enum.map(not_matched_actions, &encode_merge_action(&1, source_plan, source_plan_id)),
           not_matched_by_source_actions:
             Enum.map(
               not_matched_by_source_actions,
               &encode_merge_action(&1, source_plan, source_plan_id)
             ),
           with_schema_evolution: schema_evolution
         }}
    }

    {command, counter}
  end

  # --- SqlCommand ---
  #
  # PySpark mirror: `cmd.sql_command.input.CopyFrom(SQL_relation)`.
  # The flat `sql/args/pos_args/named_arguments/pos_arguments` fields on
  # SqlCommand are all deprecated in proto; only `input` (a SQL Relation)
  # is current.

  def encode_command({:sql_command, query, args}, counter) do
    {relation, counter} = PlanEncoder.encode_relation({:sql, query, args}, counter)
    {:sql, sql} = relation.rel_type

    # Populate both `input` (current) and the legacy flat fields so that
    # Spark 3.5 servers, which do not yet understand field 6 (`input`),
    # can still execute the command via the deprecated fields.
    sql_cmd = %Spark.Connect.SqlCommand{
      input: relation,
      sql: sql.query,
      args: sql.args,
      pos_args: sql.pos_args,
      named_arguments: sql.named_arguments,
      pos_arguments: sql.pos_arguments
    }

    command = %Command{command_type: {:sql_command, sql_cmd}}
    {command, counter}
  end

  # --- GetResourcesCommand ---

  def encode_command({:get_resources_command}, counter) do
    command = %Command{
      command_type: {:get_resources_command, %Spark.Connect.GetResourcesCommand{}}
    }

    {command, counter}
  end

  # --- RegisterJavaUDF ---

  def encode_command({:register_java_udf, name, class_name, return_type, aggregate}, counter) do
    java_udf = %JavaUDF{
      class_name: class_name,
      output_type: return_type,
      aggregate: aggregate
    }

    fun = %CommonInlineUserDefinedFunction{
      function_name: name,
      deterministic: true,
      function: {:java_udf, java_udf}
    }

    command = %Command{command_type: {:register_function, fun}}
    {command, counter}
  end

  # --- RegisterUDTF (register_table_function) ---

  def encode_command(
        {:register_udtf, name, python_command, return_type, eval_type, python_ver, deterministic},
        counter
      ) do
    python_udtf = %PythonUDTF{
      return_type: return_type,
      eval_type: eval_type,
      command: python_command,
      python_ver: python_ver
    }

    udtf = %CommonInlineUserDefinedTableFunction{
      function_name: name,
      deterministic: deterministic,
      function: {:python_udtf, python_udtf}
    }

    command = %Command{command_type: {:register_table_function, udtf}}
    {command, counter}
  end

  # --- RegisterDataSource ---

  def encode_command({:register_data_source, name, python_command, python_ver}, counter) do
    data_source = %Spark.Connect.CommonInlineUserDefinedDataSource{
      name: name,
      data_source:
        {:python_data_source,
         %Spark.Connect.PythonDataSource{command: python_command, python_ver: python_ver}}
    }

    command = %Command{command_type: {:register_data_source, data_source}}
    {command, counter}
  end

  # --- CheckpointCommand ---

  def encode_command({:checkpoint, df_plan, local, eager, storage_level}, counter) do
    {relation, counter} = PlanEncoder.encode_relation(df_plan, counter)

    command = %Command{
      command_type:
        {:checkpoint_command,
         %CheckpointCommand{
           relation: relation,
           local: local,
           eager: eager,
           storage_level: storage_level
         }}
    }

    {command, counter}
  end

  # --- RemoveCachedRemoteRelationCommand ---

  def encode_command({:remove_cached_remote_relation, relation_id}, counter)
      when is_binary(relation_id) do
    command = %Command{
      command_type:
        {:remove_cached_remote_relation_command,
         %RemoveCachedRemoteRelationCommand{
           relation: %Spark.Connect.CachedRemoteRelation{relation_id: relation_id}
         }}
    }

    {command, counter}
  end

  # --- WriteStreamOperationStart ---

  def encode_command({:write_stream_operation_start, df_plan, write_opts}, counter) do
    {relation, counter} = PlanEncoder.encode_relation(df_plan, counter)

    format = Keyword.get(write_opts, :format, nil)
    options = write_opts |> Keyword.get(:options, %{}) |> stringify_options()
    output_mode = Keyword.get(write_opts, :output_mode, nil)
    query_name = Keyword.get(write_opts, :query_name, nil)
    partitioning_columns = Keyword.get(write_opts, :partition_by, [])
    clustering_columns = Keyword.get(write_opts, :cluster_by, [])

    write_proto = %WriteStreamOperationStart{
      input: relation,
      format: format || "",
      options: options,
      output_mode: output_mode || "",
      query_name: query_name || "",
      partitioning_column_names: partitioning_columns,
      clustering_column_names: clustering_columns
    }

    write_proto = apply_trigger(write_proto, Keyword.get(write_opts, :trigger, nil))
    write_proto = apply_sink_destination(write_proto, write_opts)
    write_proto = apply_foreach(write_proto, write_opts)

    command = %Command{command_type: {:write_stream_operation_start, write_proto}}
    {command, counter}
  end

  # --- StreamingQueryCommand ---

  def encode_command({:streaming_query_command, query_id, run_id, cmd_type}, counter) do
    query_id_proto = %StreamingQueryInstanceId{id: query_id, run_id: run_id}

    cmd = %StreamingQueryCommand{
      query_id: query_id_proto,
      command: encode_sq_command(cmd_type)
    }

    command = %Command{command_type: {:streaming_query_command, cmd}}
    {command, counter}
  end

  # --- StreamingQueryListenerBusCommand ---

  def encode_command({:streaming_query_listener_bus_command, cmd_type}, counter) do
    cmd = %StreamingQueryListenerBusCommand{command: encode_listener_bus_command(cmd_type)}
    command = %Command{command_type: {:streaming_query_listener_bus_command, cmd}}
    {command, counter}
  end

  # --- StreamingQueryManagerCommand ---

  def encode_command({:streaming_query_manager_command, cmd_type}, counter) do
    cmd = %StreamingQueryManagerCommand{command: encode_sqm_command(cmd_type)}
    command = %Command{command_type: {:streaming_query_manager_command, cmd}}
    {command, counter}
  end

  # --- Private helpers ---

  # --- Declarative Pipelines ---

  def encode_command({:pipeline, pipeline_command}, counter) do
    {command_type, counter} = encode_pipeline_command(pipeline_command, counter)

    {%Command{command_type: {:pipeline_command, %PipelineCommand{command_type: command_type}}},
     counter}
  end

  defp encode_pipeline_command({:create_dataflow_graph, opts}, counter) do
    graph = %PipelineCommand.CreateDataflowGraph{
      default_catalog: Keyword.get(opts, :default_catalog),
      default_database: Keyword.get(opts, :default_database),
      sql_conf: opts |> Keyword.get(:sql_conf, %{}) |> stringify_options()
    }

    {{:create_dataflow_graph, graph}, counter}
  end

  defp encode_pipeline_command({:drop_dataflow_graph, graph_id}, counter) do
    {{:drop_dataflow_graph, %PipelineCommand.DropDataflowGraph{dataflow_graph_id: graph_id}},
     counter}
  end

  defp encode_pipeline_command({:define_output, graph_id, name, output_type, opts}, counter) do
    output = %PipelineCommand.DefineOutput{
      dataflow_graph_id: graph_id,
      output_name: name,
      output_type: encode_pipeline_output_type(output_type),
      comment: Keyword.get(opts, :comment),
      details: encode_pipeline_output_details(output_type, opts)
    }

    {{:define_output, output}, counter}
  end

  defp encode_pipeline_command(
         {:define_flow, graph_id, flow_name, target, details, opts},
         counter
       ) do
    {details, counter} = encode_pipeline_flow_details(details, counter)

    flow = %PipelineCommand.DefineFlow{
      dataflow_graph_id: graph_id,
      flow_name: flow_name,
      target_dataset_name: target,
      sql_conf: opts |> Keyword.get(:sql_conf, %{}) |> stringify_options(),
      details: details
    }

    {{:define_flow, flow}, counter}
  end

  defp encode_pipeline_command(
         {:define_sql_graph_elements, graph_id, sql_text, file_path},
         counter
       ) do
    sql = %PipelineCommand.DefineSqlGraphElements{
      dataflow_graph_id: graph_id,
      sql_text: sql_text,
      sql_file_path: file_path
    }

    {{:define_sql_graph_elements, sql}, counter}
  end

  defp encode_pipeline_command({:start_run, graph_id, opts}, counter) do
    run = %PipelineCommand.StartRun{
      dataflow_graph_id: graph_id,
      full_refresh_selection: Keyword.get(opts, :full_refresh, []),
      full_refresh_all: Keyword.get(opts, :full_refresh_all, false),
      refresh_selection: Keyword.get(opts, :refresh, []),
      dry: Keyword.get(opts, :dry, false),
      storage: Keyword.get(opts, :storage)
    }

    {{:start_run, run}, counter}
  end

  defp encode_pipeline_command(other, _counter) do
    raise ArgumentError, "unsupported pipeline command: #{inspect(other)}"
  end

  defp encode_pipeline_output_type(:table), do: :TABLE
  defp encode_pipeline_output_type(:materialized_view), do: :MATERIALIZED_VIEW
  defp encode_pipeline_output_type(:temporary_view), do: :TEMPORARY_VIEW
  defp encode_pipeline_output_type(:sink), do: :SINK

  defp encode_pipeline_output_type(other),
    do: raise(ArgumentError, "invalid pipeline output type: #{inspect(other)}")

  defp encode_pipeline_output_details(:temporary_view, _opts), do: nil

  defp encode_pipeline_output_details(:sink, opts) do
    {:sink_details,
     %PipelineCommand.DefineOutput.SinkDetails{
       options: opts |> Keyword.get(:options, %{}) |> stringify_options(),
       format: Keyword.get(opts, :format)
     }}
  end

  defp encode_pipeline_output_details(_table_or_materialized_view, opts) do
    {:table_details,
     %PipelineCommand.DefineOutput.TableDetails{
       table_properties: opts |> Keyword.get(:table_properties, %{}) |> stringify_options(),
       partition_cols: Keyword.get(opts, :partition_cols, []),
       clustering_columns: Keyword.get(opts, :cluster_by, []),
       format: Keyword.get(opts, :format),
       schema: encode_pipeline_schema(Keyword.get(opts, :schema))
     }}
  end

  defp encode_pipeline_schema(nil), do: nil
  defp encode_pipeline_schema(ddl) when is_binary(ddl), do: {:schema_string, ddl}

  defp encode_pipeline_schema({:struct, _} = struct_type),
    do: {:schema_data_type, SparkEx.Types.to_proto(struct_type)}

  defp encode_pipeline_schema(%Spark.Connect.DataType{} = data_type),
    do: {:schema_data_type, data_type}

  defp encode_pipeline_schema(other),
    do: raise(ArgumentError, "invalid pipeline table schema: #{inspect(other)}")

  defp encode_pipeline_flow_details({:relation, df_plan}, counter) do
    {relation, counter} = PlanEncoder.encode_relation(df_plan, counter)

    {{:relation_flow_details,
      %PipelineCommand.DefineFlow.WriteRelationFlowDetails{relation: relation}}, counter}
  end

  defp encode_pipeline_flow_details({:auto_cdc, source, opts}, counter) do
    details = %PipelineCommand.DefineFlow.AutoCdcFlowDetails{
      source: source,
      keys: encode_pipeline_exprs(opts, :keys),
      sequence_by: opts |> Keyword.fetch!(:sequence_by) |> PlanEncoder.encode_expression(),
      apply_as_deletes: encode_pipeline_optional_expr(Keyword.get(opts, :apply_as_deletes)),
      column_list: encode_pipeline_exprs(opts, :column_list),
      except_column_list: encode_pipeline_exprs(opts, :except_column_list),
      stored_as_scd_type: encode_pipeline_scd_type(Keyword.get(opts, :stored_as_scd_type)),
      track_history_column_list: encode_pipeline_exprs(opts, :track_history_column_list),
      track_history_except_column_list:
        encode_pipeline_exprs(opts, :track_history_except_column_list)
    }

    {{:auto_cdc_flow_details, details}, counter}
  end

  defp encode_pipeline_exprs(opts, key) do
    opts |> Keyword.get(key, []) |> Enum.map(&PlanEncoder.encode_expression/1)
  end

  defp encode_pipeline_optional_expr(nil), do: nil
  defp encode_pipeline_optional_expr(expr), do: PlanEncoder.encode_expression(expr)

  defp encode_pipeline_scd_type(nil), do: :SCD_TYPE_UNSPECIFIED
  defp encode_pipeline_scd_type(1), do: :SCD_TYPE_1
  defp encode_pipeline_scd_type(2), do: :SCD_TYPE_2

  defp encode_pipeline_scd_type(other),
    do: raise(ArgumentError, "stored_as_scd_type must be 1 or 2, got: #{inspect(other)}")

  defp encode_merge_action(
         {action_type, condition_expr, assignments},
         source_plan,
         source_plan_id
       ) do
    action_type_enum =
      case action_type do
        :delete -> :ACTION_TYPE_DELETE
        :insert -> :ACTION_TYPE_INSERT
        :insert_star -> :ACTION_TYPE_INSERT_STAR
        :update -> :ACTION_TYPE_UPDATE
        :update_star -> :ACTION_TYPE_UPDATE_STAR
      end

    condition =
      case condition_expr do
        nil ->
          nil

        expr ->
          expr
          |> rewrite_merge_expr(source_plan, source_plan_id)
          |> PlanEncoder.encode_expression()
      end

    encoded_assignments =
      Enum.map(assignments, fn {key_expr, value_expr} ->
        %MergeAction.Assignment{
          key:
            key_expr
            |> rewrite_merge_expr(source_plan, source_plan_id)
            |> PlanEncoder.encode_expression(),
          value:
            value_expr
            |> rewrite_merge_expr(source_plan, source_plan_id)
            |> PlanEncoder.encode_expression()
        }
      end)

    %Expression{
      expr_type:
        {:merge_action,
         %MergeAction{
           action_type: action_type_enum,
           condition: condition,
           assignments: encoded_assignments
         }}
    }
  end

  defp rewrite_merge_expr({:col, name, referenced_plan}, source_plan, source_plan_id)
       when is_binary(name) and not is_integer(referenced_plan) do
    if same_plan_ref?(referenced_plan, source_plan) do
      {:col, name, source_plan_id}
    else
      {:col, name}
    end
  end

  defp rewrite_merge_expr(%SparkEx.Column{expr: expr} = col, source_plan, source_plan_id) do
    %{col | expr: rewrite_merge_expr(expr, source_plan, source_plan_id)}
  end

  defp rewrite_merge_expr(list, source_plan, source_plan_id) when is_list(list) do
    Enum.map(list, &rewrite_merge_expr(&1, source_plan, source_plan_id))
  end

  defp rewrite_merge_expr(tuple, source_plan, source_plan_id) when is_tuple(tuple) do
    tuple
    |> Tuple.to_list()
    |> Enum.map(&rewrite_merge_expr(&1, source_plan, source_plan_id))
    |> List.to_tuple()
  end

  defp rewrite_merge_expr(value, _source_plan, _source_plan_id), do: value

  defp same_plan_ref?(left, right) do
    normalize_plan_ref(left) == normalize_plan_ref(right)
  end

  defp normalize_plan_ref({:plan_id, _id, plan}), do: normalize_plan_ref(plan)
  defp normalize_plan_ref(%{plan: plan}), do: normalize_plan_ref(plan)
  defp normalize_plan_ref(other), do: other

  defp encode_save_type(opts) do
    path = Keyword.get(opts, :path, nil)
    table = Keyword.get(opts, :table, nil)
    insert_into = Keyword.get(opts, :insert_into, nil)

    cond do
      path != nil ->
        {:path, path}

      table != nil ->
        {:table,
         %WriteOperation.SaveTable{
           table_name: table,
           save_method: :TABLE_SAVE_METHOD_SAVE_AS_TABLE
         }}

      insert_into != nil ->
        {:table,
         %WriteOperation.SaveTable{
           table_name: insert_into,
           save_method: :TABLE_SAVE_METHOD_INSERT_INTO
         }}

      true ->
        nil
    end
  end

  defp apply_save_type(write_op, nil), do: write_op
  defp apply_save_type(write_op, save_type), do: %{write_op | save_type: save_type}

  defp encode_bucket_by(opts) do
    case Keyword.get(opts, :bucket_by, nil) do
      {num_buckets, columns} when is_integer(num_buckets) and is_list(columns) ->
        %WriteOperation.BucketBy{
          num_buckets: num_buckets,
          bucket_column_names: columns
        }

      nil ->
        nil

      other ->
        raise ArgumentError,
              "bucket_by must be {num_buckets, columns} or nil, got: #{inspect(other)}"
    end
  end

  defp encode_save_mode(nil), do: :SAVE_MODE_UNSPECIFIED
  defp encode_save_mode(:append), do: :SAVE_MODE_APPEND
  defp encode_save_mode(:overwrite), do: :SAVE_MODE_OVERWRITE
  defp encode_save_mode(:error_if_exists), do: :SAVE_MODE_ERROR_IF_EXISTS
  defp encode_save_mode(:ignore), do: :SAVE_MODE_IGNORE

  defp encode_save_mode(other),
    do: raise(ArgumentError, "invalid save mode: #{inspect(other)}")

  defp encode_v2_mode(:create), do: :MODE_CREATE
  defp encode_v2_mode(:overwrite), do: :MODE_OVERWRITE
  defp encode_v2_mode(:overwrite_partitions), do: :MODE_OVERWRITE_PARTITIONS
  defp encode_v2_mode(:append), do: :MODE_APPEND
  defp encode_v2_mode(:replace), do: :MODE_REPLACE
  defp encode_v2_mode(:create_or_replace), do: :MODE_CREATE_OR_REPLACE

  defp encode_v2_mode(other),
    do: raise(ArgumentError, "invalid V2 write mode: #{inspect(other)}")

  defp stringify_options(opts) when is_map(opts) do
    opts
    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
    |> Map.new(fn {k, v} -> {to_string(k), to_string(v)} end)
  end

  # --- Streaming helpers ---

  defp apply_trigger(proto, nil), do: proto

  defp apply_trigger(proto, {:processing_time, interval}) do
    validate_trigger_interval!(:processing_time, interval)
    %{proto | trigger: {:processing_time_interval, interval}}
  end

  defp apply_trigger(proto, :available_now), do: %{proto | trigger: {:available_now, true}}

  defp apply_trigger(proto, :once) do
    IO.warn(
      "Trigger.Once is deprecated (since Spark 3.4); use `:available_now` to drain all " <>
        "available data in a single batch. Spark 4.x servers still accept `:once`, but it " <>
        "may be removed in a future Spark release."
    )

    %{proto | trigger: {:once, true}}
  end

  defp apply_trigger(proto, {:continuous, interval}) do
    validate_trigger_interval!(:continuous, interval)
    %{proto | trigger: {:continuous_checkpoint_interval, interval}}
  end

  defp apply_trigger(proto, {:real_time, duration}) do
    validate_trigger_interval!(:real_time, duration)
    %{proto | trigger: {:real_time_batch_duration, duration}}
  end

  defp validate_trigger_interval!(kind, interval)
       when is_binary(interval) and byte_size(interval) > 0 do
    if String.trim(interval) == "" do
      raise ArgumentError,
            "#{kind} trigger interval must be a non-empty string, got: #{inspect(interval)}"
    end

    :ok
  end

  defp validate_trigger_interval!(kind, interval) do
    raise ArgumentError,
          "#{kind} trigger interval must be a non-empty string, got: #{inspect(interval)}"
  end

  defp apply_sink_destination(proto, opts) do
    path = Keyword.get(opts, :path, nil)
    table_name = Keyword.get(opts, :table_name, nil)

    cond do
      table_name != nil -> %{proto | sink_destination: {:table_name, table_name}}
      path != nil -> %{proto | sink_destination: {:path, path}}
      true -> proto
    end
  end

  defp apply_foreach(proto, opts) do
    foreach_writer = Keyword.get(opts, :foreach_writer, nil)
    foreach_batch = Keyword.get(opts, :foreach_batch, nil)

    if foreach_writer != nil and foreach_batch != nil do
      raise ArgumentError,
            "cannot set both :foreach_writer and :foreach_batch on a streaming writer"
    end

    proto =
      if foreach_writer do
        %{proto | foreach_writer: foreach_writer}
      else
        proto
      end

    if foreach_batch do
      %{proto | foreach_batch: foreach_batch}
    else
      proto
    end
  end

  defp encode_sq_command({:status}), do: {:status, true}
  defp encode_sq_command({:stop}), do: {:stop, true}
  defp encode_sq_command({:process_all_available}), do: {:process_all_available, true}
  defp encode_sq_command({:recent_progress}), do: {:recent_progress, true}
  defp encode_sq_command({:last_progress}), do: {:last_progress, true}
  defp encode_sq_command({:exception}), do: {:exception, true}

  defp encode_sq_command({:explain, extended}) do
    {:explain, %StreamingQueryCommand.ExplainCommand{extended: extended}}
  end

  defp encode_sq_command({:await_termination, nil}) do
    {:await_termination, %StreamingQueryCommand.AwaitTerminationCommand{}}
  end

  defp encode_sq_command({:await_termination, timeout_ms}) do
    {:await_termination, %StreamingQueryCommand.AwaitTerminationCommand{timeout_ms: timeout_ms}}
  end

  defp encode_sqm_command({:active}), do: {:active, true}
  defp encode_sqm_command({:get_query, id}), do: {:get_query, id}
  defp encode_sqm_command({:reset_terminated}), do: {:reset_terminated, true}
  defp encode_sqm_command({:list_listeners}), do: {:list_listeners, true}

  defp encode_sqm_command({:await_any_termination, timeout_ms}) do
    {:await_any_termination,
     %StreamingQueryManagerCommand.AwaitAnyTerminationCommand{timeout_ms: timeout_ms}}
  end

  defp encode_sqm_command({:add_listener, listener_id, listener_payload}) do
    {:add_listener,
     %StreamingQueryManagerCommand.StreamingQueryListenerCommand{
       id: listener_id,
       listener_payload: listener_payload
     }}
  end

  defp encode_sqm_command({:remove_listener, listener_id, listener_payload}) do
    {:remove_listener,
     %StreamingQueryManagerCommand.StreamingQueryListenerCommand{
       id: listener_id,
       listener_payload: listener_payload
     }}
  end

  defp encode_listener_bus_command(:add), do: {:add_listener_bus_listener, true}
  defp encode_listener_bus_command(:remove), do: {:remove_listener_bus_listener, true}
end
