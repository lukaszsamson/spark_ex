defmodule SparkEx.Connect.PlanEncoder do
  @moduledoc false

  alias Spark.Connect.{
    CachedLocalRelation,
    CachedRemoteRelation,
    Catalog,
    ChunkedCachedLocalRelation,
    DataType,
    Expression,
    LocalRelation,
    NearestByJoin,
    Plan,
    Relation,
    RelationCommon,
    SQL,
    ToSchema,
    Range,
    WithRelations
  }

  alias SparkEx.Column

  @doc """
  Encodes an internal plan into a `Spark.Connect.Plan` proto.

  Returns `{plan, new_counter}`.
  """
  @spec encode(term(), non_neg_integer()) :: {Plan.t(), non_neg_integer()}
  def encode(plan, counter) do
    {plan, counter} = attach_with_relations(plan, counter)

    case plan do
      {:compressed_operation, data, op_type, codec} ->
        compressed = %Plan.CompressedOperation{
          data: data,
          op_type: op_type,
          compression_codec: codec
        }

        {%Plan{op_type: {:compressed_operation, compressed}}, counter}

      _ ->
        {relation, counter} = encode_relation(plan, counter)
        {%Plan{op_type: {:root, relation}}, counter}
    end
  end

  @doc """
  Encodes an internal plan into a `Spark.Connect.Relation` proto.

  Returns `{relation, new_counter}`.
  """
  @spec encode_relation(term(), non_neg_integer()) :: {Relation.t(), non_neg_integer()}
  def encode_relation({:sql, query, args}, counter) do
    {plan_id, counter} = next_id(counter)

    sql = encode_sql_relation(query, args)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:sql, sql}
    }

    {relation, counter}
  end

  def encode_relation({:plan_id, plan_id, plan}, counter) do
    {plan, counter} = attach_with_relations(plan, counter)
    {relation, counter} = encode_relation(plan, counter)
    relation = put_in(relation.common.plan_id, plan_id)
    {relation, counter}
  end

  # Query shapes requiring relation references (used by subquery/reference forms).
  def encode_relation({:with_relations, root_plan, reference_plans}, counter) do
    {plan_id, counter} = next_id(counter)
    {root, counter} = encode_relation(root_plan, counter)

    reference_plans =
      if Enum.all?(reference_plans, &explicit_reference_plan?/1) do
        reference_plan_ids =
          reference_plans
          |> Enum.map(&extract_referenced_plan_id/1)
          |> Enum.map(fn {id, _plan} -> id end)
          |> MapSet.new()

        used_reference_ids =
          collect_expression_plan_ids_from_relation(root, MapSet.new())
          |> MapSet.intersection(reference_plan_ids)

        Enum.filter(reference_plans, fn ref_plan ->
          {id, _plan} = extract_referenced_plan_id(ref_plan)
          MapSet.member?(used_reference_ids, id)
        end)
      else
        reference_plans
      end

    if reference_plans == [] do
      {root, counter}
    else
      {references, counter} =
        Enum.map_reduce(reference_plans, counter, fn ref_plan, acc ->
          encode_relation(ref_plan, acc)
        end)

      relation = %Relation{
        common: %RelationCommon{plan_id: plan_id},
        rel_type: {:with_relations, %WithRelations{root: root, references: references}}
      }

      {relation, counter}
    end
  end

  def encode_relation({:range, start, end_, step, num_partitions}, counter) do
    {plan_id, counter} = next_id(counter)

    range = %Range{
      start: start,
      end: end_,
      step: step,
      num_partitions: num_partitions
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:range, range}
    }

    {relation, counter}
  end

  # --- Local relation types ---

  def encode_relation({:local_relation, data, schema}, counter) do
    {plan_id, counter} = next_id(counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:local_relation, %LocalRelation{data: data, schema: schema}}
    }

    {relation, counter}
  end

  def encode_relation({:cached_local_relation, hash}, counter) do
    {plan_id, counter} = next_id(counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:cached_local_relation, %CachedLocalRelation{hash: hash}}
    }

    {relation, counter}
  end

  def encode_relation({:chunked_cached_local_relation, data_hashes, schema_hash}, counter) do
    {plan_id, counter} = next_id(counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:chunked_cached_local_relation,
         %ChunkedCachedLocalRelation{
           dataHashes: data_hashes,
           schemaHash: schema_hash
         }}
    }

    {relation, counter}
  end

  def encode_relation({:cached_remote_relation, relation_id}, counter) do
    {plan_id, counter} = next_id(counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:cached_remote_relation, %CachedRemoteRelation{relation_id: relation_id}}
    }

    {relation, counter}
  end

  def encode_relation({:limit, child_plan, n}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:limit, %Spark.Connect.Limit{input: child, limit: n}}
    }

    {relation, counter}
  end

  # --- Milestone 2: Read ---

  def encode_relation({:read_named_table, table_name, options}, counter) do
    {plan_id, counter} = next_id(counter)

    read = %Spark.Connect.Read{
      is_streaming: false,
      read_type:
        {:named_table,
         %Spark.Connect.Read.NamedTable{
           unparsed_identifier: table_name,
           options: options
         }}
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:read, read}
    }

    {relation, counter}
  end

  def encode_relation({:read_data_source, format, paths, schema, options}, counter) do
    encode_relation({:read_data_source, format, paths, schema, options, []}, counter)
  end

  def encode_relation({:read_data_source, format, paths, schema, options, predicates}, counter) do
    {plan_id, counter} = next_id(counter)

    read = %Spark.Connect.Read{
      is_streaming: false,
      read_type:
        {:data_source,
         %Spark.Connect.Read.DataSource{
           format: format,
           schema: schema,
           paths: paths,
           options: options,
           predicates: predicates
         }}
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:read, read}
    }

    {relation, counter}
  end

  # --- Milestone 14: Streaming Reads ---

  def encode_relation({:read_named_table_streaming, table_name, options}, counter) do
    {plan_id, counter} = next_id(counter)

    read = %Spark.Connect.Read{
      is_streaming: true,
      read_type:
        {:named_table,
         %Spark.Connect.Read.NamedTable{
           unparsed_identifier: table_name,
           options: options
         }}
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:read, read}
    }

    {relation, counter}
  end

  def encode_relation({:read_data_source_streaming, format, paths, schema, options}, counter) do
    encode_relation({:read_data_source_streaming, format, paths, schema, options, nil}, counter)
  end

  def encode_relation(
        {:read_data_source_streaming, format, paths, schema, options, source_name},
        counter
      ) do
    {plan_id, counter} = next_id(counter)

    read = %Spark.Connect.Read{
      is_streaming: true,
      read_type:
        {:data_source,
         %Spark.Connect.Read.DataSource{
           format: format,
           schema: schema,
           paths: paths,
           options: options,
           source_name: source_name
         }}
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:read, read}
    }

    {relation, counter}
  end

  def encode_relation({:relation_changes, table_name, options, is_streaming}, counter) do
    {plan_id, counter} = next_id(counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:relation_changes,
         %Spark.Connect.RelationChanges{
           unparsed_identifier: table_name,
           options: options,
           is_streaming: is_streaming
         }}
    }

    {relation, counter}
  end

  # --- Milestone 2: Project ---

  def encode_relation({:project, child_plan, expressions}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    exprs = Enum.map(expressions, &encode_expression/1)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:project, %Spark.Connect.Project{input: child, expressions: exprs}}
    }

    {relation, counter}
  end

  # --- Milestone 2: Filter ---

  def encode_relation({:filter, child_plan, condition}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    cond_expr = encode_expression(condition)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:filter, %Spark.Connect.Filter{input: child, condition: cond_expr}}
    }

    {relation, counter}
  end

  # --- Milestone 2: Sort ---

  def encode_relation({:sort, child_plan, sort_orders}, counter) do
    encode_relation({:sort, child_plan, sort_orders, true}, counter)
  end

  def encode_relation({:sort, child_plan, sort_orders, is_global}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)
    orders = Enum.map(sort_orders, &encode_sort_order/1)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:sort, %Spark.Connect.Sort{input: child, order: orders, is_global: is_global}}
    }

    {relation, counter}
  end

  # --- Milestone 2: WithColumns ---

  def encode_relation({:with_columns, child_plan, aliases}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    alias_protos =
      Enum.map(aliases, fn
        {:alias, expr, name} ->
          %Expression.Alias{
            expr: encode_expression(expr),
            name: [name]
          }

        {:alias, expr, name, metadata} ->
          %Expression.Alias{
            expr: encode_expression(expr),
            name: [name],
            metadata: metadata
          }
      end)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:with_columns, %Spark.Connect.WithColumns{input: child, aliases: alias_protos}}
    }

    {relation, counter}
  end

  # --- Milestone 2: Drop ---

  def encode_relation({:drop, child_plan, column_names}, counter) do
    encode_relation({:drop, child_plan, column_names, []}, counter)
  end

  def encode_relation({:drop, child_plan, column_names, col_exprs}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    columns = Enum.map(col_exprs, &encode_expression/1)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:drop, %Spark.Connect.Drop{input: child, column_names: column_names, columns: columns}}
    }

    {relation, counter}
  end

  # --- Milestone 2: ShowString ---

  def encode_relation({:show_string, child_plan, num_rows, truncate, vertical}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:show_string,
         %Spark.Connect.ShowString{
           input: child,
           num_rows: num_rows,
           truncate: truncate,
           vertical: vertical
         }}
    }

    {relation, counter}
  end

  # --- Milestone 3: Aggregate ---

  def encode_relation({:aggregate, child_plan, group_type, grouping_exprs, agg_exprs}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:aggregate,
         %Spark.Connect.Aggregate{
           input: child,
           group_type: encode_group_type(group_type),
           grouping_expressions: Enum.map(grouping_exprs, &encode_expression/1),
           aggregate_expressions: Enum.map(agg_exprs, &encode_expression/1)
         }}
    }

    {relation, counter}
  end

  def encode_relation(
        {:aggregate, child_plan, :grouping_sets, grouping_exprs, agg_exprs, grouping_sets},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    grouping_sets_proto =
      Enum.map(grouping_sets, fn set ->
        %Spark.Connect.Aggregate.GroupingSets{
          grouping_set: Enum.map(set, &encode_expression/1)
        }
      end)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:aggregate,
         %Spark.Connect.Aggregate{
           input: child,
           group_type: :GROUP_TYPE_GROUPING_SETS,
           grouping_expressions: Enum.map(grouping_exprs, &encode_expression/1),
           aggregate_expressions: Enum.map(agg_exprs, &encode_expression/1),
           grouping_sets: grouping_sets_proto
         }}
    }

    {relation, counter}
  end

  def encode_relation(
        {:aggregate, child_plan, :pivot, grouping_exprs, agg_exprs, pivot_col, pivot_values},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    pivot_values_protos =
      case pivot_values do
        nil -> []
        vals -> Enum.map(vals, &encode_literal/1)
      end

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:aggregate,
         %Spark.Connect.Aggregate{
           input: child,
           group_type: :GROUP_TYPE_PIVOT,
           grouping_expressions: Enum.map(grouping_exprs, &encode_expression/1),
           aggregate_expressions: Enum.map(agg_exprs, &encode_expression/1),
           pivot: %Spark.Connect.Aggregate.Pivot{
             col: encode_expression(pivot_col),
             values: pivot_values_protos
           }
         }}
    }

    {relation, counter}
  end

  # --- Milestone 3: Join ---

  def encode_relation(
        {:join, left_plan, right_plan, join_condition, join_type, using_columns},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    using_columns = using_columns || []

    join_cond =
      case join_condition do
        nil -> nil
        expr -> encode_expression(expr)
      end

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:join,
         %Spark.Connect.Join{
           left: left,
           right: right,
           join_condition: join_cond,
           join_type: encode_join_type(join_type),
           using_columns: using_columns
         }}
    }

    {relation, counter}
  end

  # --- Milestone 3: Deduplicate ---

  def encode_relation({:deduplicate, child_plan, column_names, all_columns}, counter) do
    encode_relation({:deduplicate, child_plan, column_names, all_columns, false}, counter)
  end

  def encode_relation(
        {:deduplicate, child_plan, column_names, all_columns, within_watermark},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:deduplicate,
         %Spark.Connect.Deduplicate{
           input: child,
           column_names: column_names || [],
           all_columns_as_keys: all_columns,
           within_watermark: within_watermark
         }}
    }

    {relation, counter}
  end

  # --- Milestone 3: SetOperation ---

  def encode_relation({:set_operation, left_plan, right_plan, op_type, is_all}, counter) do
    encode_relation({:set_operation, left_plan, right_plan, op_type, is_all, []}, counter)
  end

  def encode_relation({:set_operation, left_plan, right_plan, op_type, is_all, opts}, counter) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:set_op,
         %Spark.Connect.SetOperation{
           left_input: left,
           right_input: right,
           set_op_type: encode_set_op_type(op_type),
           is_all: is_all,
           by_name: Keyword.get(opts, :by_name, false),
           allow_missing_columns: Keyword.get(opts, :allow_missing_columns, false)
         }}
    }

    {relation, counter}
  end

  # --- Milestone 10: DataFrame Parity Pack A ---

  def encode_relation({:offset, child_plan, n}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:offset, %Spark.Connect.Offset{input: child, offset: n}}
    }

    {relation, counter}
  end

  def encode_relation({:tail, child_plan, n}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:tail, %Spark.Connect.Tail{input: child, limit: n}}
    }

    {relation, counter}
  end

  def encode_relation({:to_df, child_plan, column_names}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:to_df, %Spark.Connect.ToDF{input: child, column_names: column_names}}
    }

    {relation, counter}
  end

  def encode_relation({:with_columns_renamed, child_plan, renames}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    string_renames =
      Enum.map(renames, fn {old_name, new_name} -> {to_string(old_name), to_string(new_name)} end)

    rename_entries =
      Enum.map(string_renames, fn {old_name, new_name} ->
        %Spark.Connect.WithColumnsRenamed.Rename{
          col_name: old_name,
          new_col_name: new_name
        }
      end)

    # Populate the deprecated `rename_columns_map` for Spark 3.5 servers that
    # only read that field. The map cannot represent duplicate sources or
    # chained renames (e.g. a->b, b->c), so only emit it when the input is a
    # clean one-to-one rename. Newer servers prefer the ordered `renames`.
    rename_columns_map =
      if safe_rename_columns_map?(string_renames) do
        Map.new(string_renames)
      else
        %{}
      end

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:with_columns_renamed,
         %Spark.Connect.WithColumnsRenamed{
           input: child,
           rename_columns_map: rename_columns_map,
           renames: rename_entries
         }}
    }

    {relation, counter}
  end

  def encode_relation({:repartition, child_plan, num_partitions, shuffle}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:repartition,
         %Spark.Connect.Repartition{
           input: child,
           num_partitions: num_partitions,
           shuffle: shuffle
         }}
    }

    {relation, counter}
  end

  def encode_relation({:repartition_by_expression, child_plan, exprs, num_partitions}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:repartition_by_expression,
         %Spark.Connect.RepartitionByExpression{
           input: child,
           partition_exprs: Enum.map(exprs, &encode_expression/1),
           num_partitions: num_partitions
         }}
    }

    {relation, counter}
  end

  # --- Parse (CSV/JSON parsing within DataFrames) ---

  def encode_relation({:parse, child_plan, format, schema, options}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    format_enum =
      case format do
        :csv -> :PARSE_FORMAT_CSV
        :json -> :PARSE_FORMAT_JSON
        :xml -> :PARSE_FORMAT_XML
        _ -> :PARSE_FORMAT_UNSPECIFIED
      end

    schema_proto =
      case schema do
        nil -> nil
        s -> encode_schema(s)
      end

    options_map =
      case options do
        nil -> %{}
        opts when is_map(opts) -> Map.new(opts, fn {k, v} -> {to_string(k), to_string(v)} end)
      end

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:parse,
         %Spark.Connect.Parse{
           input: child,
           format: format_enum,
           schema: schema_proto,
           options: options_map
         }}
    }

    {relation, counter}
  end

  def encode_relation(
        {:sample, child_plan, lower_bound, upper_bound, with_replacement, seed,
         deterministic_order},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:sample,
         %Spark.Connect.Sample{
           input: child,
           lower_bound: lower_bound,
           upper_bound: upper_bound,
           with_replacement: with_replacement,
           seed: seed,
           deterministic_order: deterministic_order
         }}
    }

    {relation, counter}
  end

  def encode_relation({:hint, child_plan, name, parameters}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:hint,
         %Spark.Connect.Hint{
           input: child,
           name: name,
           parameters: Enum.map(parameters, &encode_expression/1)
         }}
    }

    {relation, counter}
  end

  def encode_relation(
        {:unpivot, child_plan, ids, values, variable_column_name, value_column_name},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    values_proto =
      case values do
        nil ->
          nil

        vals when is_list(vals) ->
          %Spark.Connect.Unpivot.Values{values: Enum.map(vals, &encode_expression/1)}
      end

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:unpivot,
         %Spark.Connect.Unpivot{
           input: child,
           ids: Enum.map(ids, &encode_expression/1),
           values: values_proto,
           variable_column_name: variable_column_name,
           value_column_name: value_column_name
         }}
    }

    {relation, counter}
  end

  def encode_relation({:transpose, child_plan, index_columns}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:transpose,
         %Spark.Connect.Transpose{
           input: child,
           index_columns: Enum.map(index_columns, &encode_expression/1)
         }}
    }

    {relation, counter}
  end

  def encode_relation({:html_string, child_plan, num_rows, truncate}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:html_string,
         %Spark.Connect.HtmlString{input: child, num_rows: num_rows, truncate: truncate}}
    }

    {relation, counter}
  end

  def encode_relation({:with_watermark, child_plan, event_time, delay_threshold}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:with_watermark,
         %Spark.Connect.WithWatermark{
           input: child,
           event_time: event_time,
           delay_threshold: delay_threshold
         }}
    }

    {relation, counter}
  end

  def encode_relation({:subquery_alias, child_plan, alias_name}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:subquery_alias, %Spark.Connect.SubqueryAlias{input: child, alias: alias_name}}
    }

    {relation, counter}
  end

  def encode_relation({:to_schema, child_plan, schema}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:to_schema, %ToSchema{input: child, schema: encode_schema(schema)}}
    }

    {relation, counter}
  end

  def encode_relation({:zip, left_plan, right_plan}, counter) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:zip, %Spark.Connect.Zip{left: left, right: right}}
    }

    {relation, counter}
  end

  def encode_relation(
        {:nearest_by_join, left_plan, right_plan, ranking_expression, num_results, join_type,
         mode, direction},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:nearest_by_join,
         %NearestByJoin{
           left: left,
           right: right,
           ranking_expression: encode_expression(ranking_expression),
           num_results: num_results,
           join_type: join_type,
           mode: mode,
           direction: direction
         }}
    }

    {relation, counter}
  end

  def encode_relation(
        {:as_of_join, left_plan, right_plan, left_as_of, right_as_of, join_expr, using_columns,
         join_type, tolerance, allow_exact_matches, direction},
        counter
      ) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    as_of_join = %Spark.Connect.AsOfJoin{
      left: left,
      right: right
    }

    as_of_join =
      if left_as_of == {:lit, nil} do
        as_of_join
      else
        %{as_of_join | left_as_of: encode_expression(left_as_of)}
      end

    as_of_join =
      if right_as_of == {:lit, nil} do
        as_of_join
      else
        %{as_of_join | right_as_of: encode_expression(right_as_of)}
      end

    as_of_join =
      if join_expr == {:lit, nil} do
        as_of_join
      else
        %{as_of_join | join_expr: encode_expression(join_expr)}
      end

    as_of_join =
      if using_columns == [],
        do: as_of_join,
        else: %{as_of_join | using_columns: using_columns}

    as_of_join =
      if join_type == nil,
        do: as_of_join,
        else: %{as_of_join | join_type: to_string(join_type)}

    as_of_join =
      if tolerance == {:lit, nil} do
        as_of_join
      else
        %{as_of_join | tolerance: encode_expression(tolerance)}
      end

    as_of_join =
      if allow_exact_matches == nil,
        do: as_of_join,
        else: %{as_of_join | allow_exact_matches: allow_exact_matches}

    as_of_join =
      if direction == nil,
        do: as_of_join,
        else: %{as_of_join | direction: direction}

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:as_of_join, as_of_join}
    }

    {relation, counter}
  end

  def encode_relation({:lateral_join, left_plan, right_plan, join_condition, join_type}, counter) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    lateral_join =
      case join_condition do
        nil ->
          %Spark.Connect.LateralJoin{
            left: left,
            right: right,
            join_type: encode_join_type(join_type)
          }

        _ ->
          %Spark.Connect.LateralJoin{
            left: left,
            right: right,
            join_condition: encode_expression(join_condition),
            join_type: encode_join_type(join_type)
          }
      end

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:lateral_join, lateral_join}
    }

    {relation, counter}
  end

  def encode_relation({:collect_metrics, child_plan, name, metrics}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:collect_metrics,
         %Spark.Connect.CollectMetrics{
           input: child,
           name: name,
           metrics: Enum.map(metrics, &encode_expression/1)
         }}
    }

    {relation, counter}
  end

  # --- NA Relations ---

  def encode_relation({:na_fill, child_plan, cols, values}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:fill_na,
         %Spark.Connect.NAFill{
           input: child,
           cols: cols,
           values: Enum.map(values, &encode_na_literal/1)
         }}
    }

    {relation, counter}
  end

  def encode_relation({:na_drop, child_plan, cols, min_non_nulls}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:drop_na,
         %Spark.Connect.NADrop{
           input: child,
           cols: cols,
           min_non_nulls: min_non_nulls
         }}
    }

    {relation, counter}
  end

  def encode_relation({:na_replace, child_plan, cols, replacements}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    encoded_replacements =
      Enum.map(replacements, fn {old_val, new_val} ->
        %Spark.Connect.NAReplace.Replacement{
          old_value: encode_na_replace_literal(old_val),
          new_value: encode_na_replace_literal(new_val)
        }
      end)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:replace,
         %Spark.Connect.NAReplace{
           input: child,
           cols: cols,
           replacements: encoded_replacements
         }}
    }

    {relation, counter}
  end

  # --- Stat Relations ---

  def encode_relation({:stat_describe, child_plan, cols}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:describe, %Spark.Connect.StatDescribe{input: child, cols: cols}}
    }

    {relation, counter}
  end

  def encode_relation({:stat_summary, child_plan, statistics}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:summary, %Spark.Connect.StatSummary{input: child, statistics: statistics}}
    }

    {relation, counter}
  end

  def encode_relation({:stat_corr, child_plan, col1, col2, method}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:corr, %Spark.Connect.StatCorr{input: child, col1: col1, col2: col2, method: method}}
    }

    {relation, counter}
  end

  def encode_relation({:stat_cov, child_plan, col1, col2}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:cov, %Spark.Connect.StatCov{input: child, col1: col1, col2: col2}}
    }

    {relation, counter}
  end

  def encode_relation({:stat_crosstab, child_plan, col1, col2}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:crosstab, %Spark.Connect.StatCrosstab{input: child, col1: col1, col2: col2}}
    }

    {relation, counter}
  end

  def encode_relation({:stat_freq_items, child_plan, cols, support}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:freq_items, %Spark.Connect.StatFreqItems{input: child, cols: cols, support: support}}
    }

    {relation, counter}
  end

  def encode_relation({:stat_approx_quantile, child_plan, cols, probs, rel_error}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:approx_quantile,
         %Spark.Connect.StatApproxQuantile{
           input: child,
           cols: cols,
           probabilities: probs,
           relative_error: rel_error
         }}
    }

    {relation, counter}
  end

  def encode_relation({:stat_sample_by, child_plan, col_expr, fractions, seed}, counter) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    encoded_fractions =
      Enum.map(fractions, fn {stratum, fraction} ->
        %Spark.Connect.StatSampleBy.Fraction{
          stratum: encode_literal(stratum),
          fraction: fraction
        }
      end)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:sample_by,
         %Spark.Connect.StatSampleBy{
           input: child,
           col: encode_expression(col_expr),
           fractions: encoded_fractions,
           seed: seed
         }}
    }

    {relation, counter}
  end

  # --- Table-Valued Functions ---

  def encode_relation({:table_valued_function, function_name, arg_exprs}, counter) do
    {plan_id, counter} = next_id(counter)

    encoded_args = Enum.map(arg_exprs, &encode_expression/1)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:unresolved_table_valued_function,
         %Spark.Connect.UnresolvedTableValuedFunction{
           function_name: function_name,
           arguments: encoded_args
         }}
    }

    {relation, counter}
  end

  # --- Inline UDTF as Relation ---

  def encode_relation(
        {:inline_udtf, function_name, arg_exprs, python_command, return_type, eval_type,
         python_ver, deterministic},
        counter
      ) do
    {plan_id, counter} = next_id(counter)

    python_udtf = %Spark.Connect.PythonUDTF{
      return_type: return_type,
      eval_type: eval_type,
      command: python_command,
      python_ver: python_ver
    }

    encoded_args = Enum.map(arg_exprs, &encode_expression/1)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type:
        {:common_inline_user_defined_table_function,
         %Spark.Connect.CommonInlineUserDefinedTableFunction{
           function_name: function_name,
           deterministic: deterministic,
           arguments: encoded_args,
           function: {:python_udtf, python_udtf}
         }}
    }

    {relation, counter}
  end

  # --- MapPartitions / GroupMap / CoGroupMap ---

  def encode_relation({:map_partitions, child_plan, func, opts}, counter)
      when is_list(opts) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    map_partitions = %Spark.Connect.MapPartitions{
      input: child,
      func: func,
      is_barrier: Keyword.get(opts, :is_barrier),
      profile_id: Keyword.get(opts, :profile_id)
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:map_partitions, map_partitions}
    }

    {relation, counter}
  end

  def encode_relation({:group_map, child_plan, grouping_exprs, func, opts}, counter)
      when is_list(grouping_exprs) and is_list(opts) do
    {plan_id, counter} = next_id(counter)
    {child, counter} = encode_relation(child_plan, counter)

    {initial_input, counter} =
      case Keyword.get(opts, :initial_input) do
        nil -> {nil, counter}
        plan -> encode_relation(plan, counter)
      end

    group_map = %Spark.Connect.GroupMap{
      input: child,
      grouping_expressions: Enum.map(grouping_exprs, &encode_expression/1),
      func: func,
      sorting_expressions:
        Keyword.get(opts, :sorting_expressions, []) |> Enum.map(&encode_expression/1),
      initial_input: initial_input,
      initial_grouping_expressions:
        Keyword.get(opts, :initial_grouping_expressions, []) |> Enum.map(&encode_expression/1),
      is_map_groups_with_state: Keyword.get(opts, :is_map_groups_with_state),
      output_mode: Keyword.get(opts, :output_mode),
      timeout_conf: Keyword.get(opts, :timeout_conf),
      state_schema: Keyword.get(opts, :state_schema),
      transform_with_state_info: Keyword.get(opts, :transform_with_state_info)
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:group_map, group_map}
    }

    {relation, counter}
  end

  def encode_relation(
        {:co_group_map, left_plan, left_grouping, right_plan, right_grouping, func, opts},
        counter
      )
      when is_list(left_grouping) and is_list(right_grouping) and is_list(opts) do
    {plan_id, counter} = next_id(counter)
    {left, counter} = encode_relation(left_plan, counter)
    {right, counter} = encode_relation(right_plan, counter)

    co_group_map = %Spark.Connect.CoGroupMap{
      input: left,
      input_grouping_expressions: Enum.map(left_grouping, &encode_expression/1),
      other: right,
      other_grouping_expressions: Enum.map(right_grouping, &encode_expression/1),
      func: func,
      input_sorting_expressions:
        Keyword.get(opts, :input_sorting_expressions, []) |> Enum.map(&encode_expression/1),
      other_sorting_expressions:
        Keyword.get(opts, :other_sorting_expressions, []) |> Enum.map(&encode_expression/1)
    }

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:co_group_map, co_group_map}
    }

    {relation, counter}
  end

  def encode_relation({:apply_in_pandas_with_state, _child_plan, _opts}, _counter) do
    raise ArgumentError,
          "ApplyInPandasWithState relation is not supported by SparkEx; use Python clients for stateful pandas UDFs"
  end

  def encode_relation({:ml_relation, _ml_plan}, _counter) do
    raise ArgumentError,
          "MlRelation is not supported by SparkEx; use Python or Scala clients for Spark ML"
  end

  # --- Catalog operations ---

  def encode_relation({:catalog, cat_plan}, counter) do
    {plan_id, counter} = next_id(counter)

    relation = %Relation{
      common: %RelationCommon{plan_id: plan_id},
      rel_type: {:catalog, %Catalog{cat_type: encode_catalog_type(cat_plan)}}
    }

    {relation, counter}
  end

  def encode_relation(unknown, _counter) do
    raise ArgumentError,
          "unknown plan type: #{inspect(unknown, limit: 200)}"
  end

  @doc """
  Wraps a plan in an aggregate count(*) relation.

  Returns `{plan, new_counter}`.
  """
  @spec encode_count(term(), non_neg_integer()) :: {Plan.t(), non_neg_integer()}
  def encode_count(plan, counter) do
    {plan, counter} = attach_with_relations(plan, counter)
    {child, counter} = encode_relation(plan, counter)
    {plan_id, counter} = next_id(counter)

    count_fn = %Expression{
      expr_type:
        {:unresolved_function,
         %Expression.UnresolvedFunction{
           function_name: "count",
           arguments: [
             %Expression{
               expr_type:
                 {:literal,
                  %Expression.Literal{
                    literal_type: {:integer, 1}
                  }}
             }
           ],
           is_distinct: false
         }}
    }

    aggregate = %Spark.Connect.Aggregate{
      input: child,
      group_type: :GROUP_TYPE_GROUPBY,
      grouping_expressions: [],
      aggregate_expressions: [count_fn]
    }

    plan = %Plan{
      op_type:
        {:root,
         %Relation{
           common: %RelationCommon{plan_id: plan_id},
           rel_type: {:aggregate, aggregate}
         }}
    }

    {plan, counter}
  end

  # --- Expression Encoding ---

  @doc """
  Encodes an internal expression representation into a `Spark.Connect.Expression` proto.
  """
  def encode_expression(%Column{expr: expr}), do: encode_expression(expr)

  def encode_expression({:col, name, plan_id}) when is_integer(plan_id) do
    %Expression{
      expr_type:
        {:unresolved_attribute,
         %Expression.UnresolvedAttribute{unparsed_identifier: name, plan_id: plan_id}}
    }
  end

  # Stable-id wrapper from `DataFrame.col/2`: extract the integer plan_id.
  # Reached when an expression is encoded outside the `rewrite_plan/4` pipeline
  # (e.g. WriterV2 `partitioned_by` / `overwrite_condition`).
  def encode_expression({:col, name, {:plan_id, plan_id, _plan}}) when is_integer(plan_id) do
    encode_expression({:col, name, plan_id})
  end

  @spec encode_expression(term()) :: Expression.t()
  def encode_expression({:col, name}) do
    %Expression{
      expr_type:
        {:unresolved_attribute, %Expression.UnresolvedAttribute{unparsed_identifier: name}}
    }
  end

  def encode_expression({:metadata_col, name, plan_id}) when is_integer(plan_id) do
    %Expression{
      expr_type:
        {:unresolved_attribute,
         %Expression.UnresolvedAttribute{
           unparsed_identifier: name,
           plan_id: plan_id,
           is_metadata_column: true
         }}
    }
  end

  def encode_expression({:metadata_col, name, {:plan_id, plan_id, _plan}})
      when is_integer(plan_id) do
    encode_expression({:metadata_col, name, plan_id})
  end

  def encode_expression({:metadata_col, name}) do
    %Expression{
      expr_type:
        {:unresolved_attribute,
         %Expression.UnresolvedAttribute{unparsed_identifier: name, is_metadata_column: true}}
    }
  end

  def encode_expression({:lit, []}) do
    encode_expression({:fn, "array", [], false})
  end

  def encode_expression({:lit, value}) when is_map(value) and not is_struct(value) do
    encode_map_literal_expression(value)
  end

  def encode_expression({:lit, value}) do
    encode_literal_expression(value)
  end

  def encode_expression({:expr, string}) do
    %Expression{
      expr_type: {:expression_string, %Expression.ExpressionString{expression: string}}
    }
  end

  def encode_expression({:col_regex, name, plan_id}) when is_integer(plan_id) do
    %Expression{
      expr_type:
        {:unresolved_regex, %Expression.UnresolvedRegex{col_name: name, plan_id: plan_id}}
    }
  end

  def encode_expression({:col_regex, name, {:plan_id, plan_id, _plan}})
      when is_integer(plan_id) do
    encode_expression({:col_regex, name, plan_id})
  end

  def encode_expression({:col_regex, name}) do
    %Expression{expr_type: {:unresolved_regex, %Expression.UnresolvedRegex{col_name: name}}}
  end

  # PySpark special-cases count(col("*")) to count(lit(1)) because
  # Spark Connect does not support UnresolvedStar inside count
  def encode_expression({:fn, "count", [star], false})
      when elem(star, 0) == :star and tuple_size(star) in 1..3 do
    encode_expression({:fn, "count", [{:lit, 1}], false})
  end

  def encode_expression({:fn, name, args, is_distinct}) do
    %Expression{
      expr_type:
        {:unresolved_function,
         %Expression.UnresolvedFunction{
           function_name: name,
           arguments: Enum.map(args, &encode_expression/1),
           is_distinct: is_distinct
         }}
    }
  end

  def encode_expression({:call_function, name, args}) do
    %Expression{
      expr_type:
        {:call_function,
         %Spark.Connect.CallFunction{
           function_name: name,
           arguments: Enum.map(args, &encode_expression/1)
         }}
    }
  end

  def encode_expression({:named_arg, key, value}) do
    %Expression{
      expr_type:
        {:named_argument_expression,
         %Spark.Connect.NamedArgumentExpression{key: key, value: encode_expression(value)}}
    }
  end

  def encode_expression({:alias, expr, name}) when is_binary(name) do
    %Expression{
      expr_type:
        {:alias,
         %Expression.Alias{
           expr: encode_expression(expr),
           name: [name]
         }}
    }
  end

  def encode_expression({:alias, expr, names}) when is_list(names) do
    %Expression{
      expr_type:
        {:alias,
         %Expression.Alias{
           expr: encode_expression(expr),
           name: names
         }}
    }
  end

  def encode_expression({:alias, expr, name, metadata_json}) when is_binary(name) do
    %Expression{
      expr_type:
        {:alias,
         %Expression.Alias{
           expr: encode_expression(expr),
           name: [name],
           metadata: metadata_json
         }}
    }
  end

  # Multi-name alias with metadata: PySpark raises an error for this combination
  def encode_expression({:alias, _expr, names, _metadata_json}) when is_list(names) do
    raise ArgumentError,
          "cannot provide metadata for multi-name alias (got #{length(names)} names)"
  end

  def encode_expression({:cast, expr, type_str}) do
    %Expression{
      expr_type:
        {:cast,
         %Expression.Cast{
           expr: encode_expression(expr),
           cast_to_type: encode_cast_to_type(type_str)
         }}
    }
  end

  def encode_expression({:cast, expr, type_str, mode})
      when mode in [:try, :legacy, :ansi] do
    eval_mode =
      case mode do
        :try -> :EVAL_MODE_TRY
        :legacy -> :EVAL_MODE_LEGACY
        :ansi -> :EVAL_MODE_ANSI
      end

    %Expression{
      expr_type:
        {:cast,
         %Expression.Cast{
           expr: encode_expression(expr),
           cast_to_type: encode_cast_to_type(type_str),
           eval_mode: eval_mode
         }}
    }
  end

  # --- Window expression ---

  def encode_expression({:window, fn_expr, partition_spec, order_spec, frame_spec}) do
    %Expression{
      expr_type:
        {:window,
         %Expression.Window{
           window_function: encode_expression(fn_expr),
           partition_spec: Enum.map(partition_spec, &encode_expression/1),
           order_spec: Enum.map(order_spec, &encode_sort_order/1),
           frame_spec: encode_window_frame(frame_spec)
         }}
    }
  end

  # --- Unresolved extract value (array[i], map[key], struct.field) ---

  def encode_expression({:unresolved_extract_value, child, extraction}) do
    %Expression{
      expr_type:
        {:unresolved_extract_value,
         %Expression.UnresolvedExtractValue{
           child: encode_expression(child),
           extraction: encode_expression(extraction)
         }}
    }
  end

  # --- Struct update fields (withField/dropFields) ---

  def encode_expression({:update_fields, struct_expr, field_name, value_expr})
      when is_binary(field_name) do
    %Expression{
      expr_type:
        {:update_fields,
         %Expression.UpdateFields{
           struct_expression: encode_expression(struct_expr),
           field_name: field_name,
           value_expression: maybe_encode_update_value(value_expr)
         }}
    }
  end

  # --- Lambda function ---

  def encode_expression({:lambda, body, variables}) do
    %Expression{
      expr_type:
        {:lambda_function,
         %Expression.LambdaFunction{
           function: encode_expression(body),
           arguments:
             Enum.map(variables, fn {:lambda_var, name} ->
               named_lambda_variable(name)
             end)
         }}
    }
  end

  def encode_expression({:lambda_var, name}) do
    %Expression{
      expr_type: {:unresolved_named_lambda_variable, named_lambda_variable(name)}
    }
  end

  def encode_expression({:sort_order, expr, direction, null_ordering}) do
    %Expression{
      expr_type:
        {:sort_order,
         %Expression.SortOrder{
           child: encode_expression(expr),
           direction: encode_sort_direction(direction),
           null_ordering: encode_null_ordering(null_ordering, direction)
         }}
    }
  end

  def encode_expression({:star, nil, plan_id}) when is_integer(plan_id) do
    %Expression{
      expr_type: {:unresolved_star, %Expression.UnresolvedStar{plan_id: plan_id}}
    }
  end

  def encode_expression({:star, target, plan_id})
      when is_binary(target) and is_integer(plan_id) do
    %Expression{
      expr_type:
        {:unresolved_star, %Expression.UnresolvedStar{unparsed_target: target, plan_id: plan_id}}
    }
  end

  def encode_expression({:star, target, {:plan_id, plan_id, _plan}})
      when (is_binary(target) or is_nil(target)) and is_integer(plan_id) do
    encode_expression({:star, target, plan_id})
  end

  def encode_expression({:star}) do
    %Expression{
      expr_type: {:unresolved_star, %Expression.UnresolvedStar{}}
    }
  end

  def encode_expression({:star, target}) do
    %Expression{
      expr_type: {:unresolved_star, %Expression.UnresolvedStar{unparsed_target: target}}
    }
  end

  def encode_expression({:direct_shuffle_partition_id, child_expr}) do
    %Expression{
      expr_type:
        {:direct_shuffle_partition_id,
         %Expression.DirectShufflePartitionID{
           child: encode_expression(child_expr)
         }}
    }
  end

  def encode_expression({:outer, child_expr}) do
    encode_expression(child_expr)
  end

  # --- Subquery expression ---
  # The subquery expression references a plan via plan_id. The caller is responsible
  # for encoding the referenced plan and wrapping the root in {:with_relations, ...}.

  def encode_expression({:subquery, subquery_type, plan_id, opts}) when is_integer(plan_id) do
    validate_subquery_opts!(subquery_type, opts)

    subquery_type_enum =
      case subquery_type do
        :scalar -> :SUBQUERY_TYPE_SCALAR
        :exists -> :SUBQUERY_TYPE_EXISTS
        :table_arg -> :SUBQUERY_TYPE_TABLE_ARG
        :in -> :SUBQUERY_TYPE_IN
      end

    in_values =
      case Keyword.get(opts, :in_values) do
        nil -> []
        vals -> Enum.map(vals, &encode_expression/1)
      end

    table_arg_options =
      case Keyword.get(opts, :table_arg_options) do
        nil ->
          nil

        tao ->
          %Spark.Connect.SubqueryExpression.TableArgOptions{
            partition_spec: Enum.map(Keyword.get(tao, :partition_spec, []), &encode_expression/1),
            order_spec: Enum.map(Keyword.get(tao, :order_spec, []), &encode_sort_order/1),
            with_single_partition: Keyword.get(tao, :with_single_partition)
          }
      end

    %Expression{
      expr_type:
        {:subquery_expression,
         %Spark.Connect.SubqueryExpression{
           plan_id: plan_id,
           subquery_type: subquery_type_enum,
           in_subquery_values: in_values,
           table_arg_options: table_arg_options
         }}
    }
  end

  def encode_expression({:subquery, subquery_type, referenced_plan, opts}) do
    {plan_id, _plan} = extract_referenced_plan_id(referenced_plan)
    encode_expression({:subquery, subquery_type, plan_id, opts})
  end

  # --- Private ---

  # Synthetic encoder ids are reserved from the shared session-scoped
  # `:atomics` allocator (looked up by the encoder process's own pid in
  # `SparkEx.Internal.PlanIds`). This is the same atomic that
  # `DataFrame.new/2` increments from caller processes, so an encode
  # running concurrently with caller-side DataFrame construction cannot
  # produce a duplicate plan_id. The threaded `counter` is kept for API
  # stability but plays no role in id allocation — it's just incremented
  # so existing callers that re-read the session counter still observe
  # forward motion.
  defp next_id(counter), do: {SparkEx.Internal.PlanIds.next(self()), counter + 1}

  defp attach_with_relations({:compressed_operation, _, _, _} = plan, counter) do
    {plan, counter}
  end

  defp attach_with_relations(plan, counter) do
    {updated_plan, refs, counter} = collect_subquery_references(plan, counter)

    case refs do
      [] ->
        {updated_plan, counter}

      refs ->
        wrapped = {:with_relations, updated_plan, Enum.map(refs, & &1.plan)}
        {wrapped, counter}
    end
  end

  defp collect_subquery_references(plan, counter) do
    {updated_plan, _plan_ids, refs, counter} = rewrite_plan(plan, %{}, [], counter)
    refs = retain_used_references(updated_plan, Enum.reverse(refs))
    {updated_plan, refs, counter}
  end

  defp retain_used_references(plan, refs) do
    refs_by_id = Map.new(refs, fn %{id: id} = ref -> {id, ref} end)
    used_ids = collect_bound_plan_ids(plan, MapSet.new())
    used_ids = expand_used_ref_ids(used_ids, refs_by_id, %{})

    Enum.filter(refs, fn %{id: id} ->
      MapSet.member?(used_ids, id)
    end)
  end

  defp expand_used_ref_ids(pending_ids, refs_by_id, visited_ids) do
    next_id = Enum.find(pending_ids, fn id -> not Map.has_key?(visited_ids, id) end)

    case next_id do
      nil ->
        pending_ids

      id ->
        visited_ids = Map.put(visited_ids, id, true)

        pending_ids =
          case Map.fetch(refs_by_id, id) do
            {:ok, %{plan: ref_plan}} ->
              collect_bound_plan_ids(ref_plan, pending_ids)

            :error ->
              pending_ids
          end

        expand_used_ref_ids(pending_ids, refs_by_id, visited_ids)
    end
  end

  defp collect_bound_plan_ids({:col, _name, plan_id}, acc) when is_integer(plan_id),
    do: MapSet.put(acc, plan_id)

  defp collect_bound_plan_ids({:metadata_col, _name, plan_id}, acc) when is_integer(plan_id),
    do: MapSet.put(acc, plan_id)

  defp collect_bound_plan_ids({:col_regex, _name, plan_id}, acc) when is_integer(plan_id),
    do: MapSet.put(acc, plan_id)

  defp collect_bound_plan_ids({:star, _target, plan_id}, acc) when is_integer(plan_id),
    do: MapSet.put(acc, plan_id)

  defp collect_bound_plan_ids({:subquery, _type, plan_id, _opts}, acc) when is_integer(plan_id),
    do: MapSet.put(acc, plan_id)

  defp collect_bound_plan_ids(%Column{expr: expr}, acc), do: collect_bound_plan_ids(expr, acc)

  defp collect_bound_plan_ids(list, acc) when is_list(list) do
    Enum.reduce(list, acc, &collect_bound_plan_ids/2)
  end

  defp collect_bound_plan_ids(tuple, acc) when is_tuple(tuple) do
    tuple
    |> Tuple.to_list()
    |> Enum.reduce(acc, &collect_bound_plan_ids/2)
  end

  defp collect_bound_plan_ids(%_{} = struct, acc) do
    struct
    |> Map.from_struct()
    |> Map.values()
    |> Enum.reduce(acc, &collect_bound_plan_ids/2)
  end

  defp collect_bound_plan_ids(map, acc) when is_map(map) do
    map
    |> Map.values()
    |> Enum.reduce(acc, &collect_bound_plan_ids/2)
  end

  defp collect_bound_plan_ids(_value, acc), do: acc

  defp collect_expression_plan_ids_from_relation(%Relation{} = relation, acc) do
    relation
    |> Map.from_struct()
    |> Map.values()
    |> Enum.reduce(acc, &collect_expression_plan_ids_from_value/2)
  end

  defp collect_expression_plan_ids_from_value(%Relation{} = relation, acc),
    do: collect_expression_plan_ids_from_relation(relation, acc)

  defp collect_expression_plan_ids_from_value(%Expression{expr_type: expr_type}, acc) do
    acc =
      case expr_type do
        {:unresolved_attribute, %{plan_id: plan_id}} when is_integer(plan_id) ->
          MapSet.put(acc, plan_id)

        {:unresolved_regex, %{plan_id: plan_id}} when is_integer(plan_id) ->
          MapSet.put(acc, plan_id)

        {:unresolved_star, %{plan_id: plan_id}} when is_integer(plan_id) ->
          MapSet.put(acc, plan_id)

        {:subquery_expression, %{plan_id: plan_id}} when is_integer(plan_id) ->
          MapSet.put(acc, plan_id)

        _ ->
          acc
      end

    collect_expression_plan_ids_from_value(expr_type, acc)
  end

  defp collect_expression_plan_ids_from_value(%RelationCommon{}, acc), do: acc

  defp collect_expression_plan_ids_from_value(%_{} = struct, acc) do
    struct
    |> Map.from_struct()
    |> Map.values()
    |> Enum.reduce(acc, &collect_expression_plan_ids_from_value/2)
  end

  defp collect_expression_plan_ids_from_value(list, acc) when is_list(list) do
    Enum.reduce(list, acc, &collect_expression_plan_ids_from_value/2)
  end

  defp collect_expression_plan_ids_from_value(tuple, acc) when is_tuple(tuple) do
    tuple
    |> Tuple.to_list()
    |> Enum.reduce(acc, &collect_expression_plan_ids_from_value/2)
  end

  defp collect_expression_plan_ids_from_value(map, acc) when is_map(map) do
    map
    |> Map.values()
    |> Enum.reduce(acc, &collect_expression_plan_ids_from_value/2)
  end

  defp collect_expression_plan_ids_from_value(_value, acc), do: acc

  defp explicit_reference_plan?(%{plan_id: plan_id, plan: _plan}) when is_integer(plan_id),
    do: true

  defp explicit_reference_plan?({plan_id, _plan}) when is_integer(plan_id), do: true
  defp explicit_reference_plan?({:plan_id, plan_id, _plan}) when is_integer(plan_id), do: true
  defp explicit_reference_plan?(_), do: false

  # ── rewrite_plan/4 ──
  #
  # Walks a plan term, resolving embedded column/subquery references to
  # canonical integer plan_ids and accumulating cross-plan references for
  # `with_relations`. Each clause recurses into child plan(s) first and then
  # rewrites its own expressions/aliases/sort_orders.
  #
  # With stable plan_ids assigned at DataFrame construction (via
  # `SparkEx.Internal.PlanIds`), column expressions captured from a DataFrame
  # already carry the source DataFrame's integer plan_id, and the join
  # children encoded inline carry the same id (preserved through the
  # `{:plan_id, id, inner}` wrapper). No side-aware remap is needed.
  defp rewrite_plan({:with_relations, root_plan, reference_plans}, plan_ids, refs, counter) do
    {root_plan, plan_ids, refs, counter} = rewrite_plan(root_plan, plan_ids, refs, counter)

    {reference_plans, {plan_ids, refs, counter}} =
      Enum.map_reduce(reference_plans, {plan_ids, refs, counter}, fn ref_plan, {ids, acc, ctr} ->
        {updated_ref, ids, acc, ctr} = rewrite_plan(ref_plan, ids, acc, ctr)
        {updated_ref, {ids, acc, ctr}}
      end)

    {{:with_relations, root_plan, reference_plans}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:sql, query, args}, plan_ids, refs, counter) do
    {args, plan_ids, refs, counter} = rewrite_args(args, plan_ids, refs, counter)
    {{:sql, query, args}, plan_ids, refs, counter}
  end

  # `{:plan_id, id, inner}` wraps a plan with its stable inline `common.plan_id`.
  # Produced by `SparkEx.Internal.PlanIds.wrap/2` at DataFrame construction and
  # by explicit subquery references. Recursing into `inner` is idempotent —
  # column expressions whose plan_ids are already integers are left untouched
  # by `rewrite_expr/4`.
  defp rewrite_plan({:plan_id, plan_id, inner}, plan_ids, refs, counter) do
    # Record the stable id as an inline-bound plan so a subsequent
    # `rewrite_expr/4` over a column referencing this same DataFrame
    # short-circuits in `ensure_referenced_plan_id/5` instead of adding a
    # duplicate `with_relations.references` entry. Without this, a plain
    # `df |> DataFrame.select([DataFrame.col(df, "x")])` would encode the
    # same plan twice — once as the project's inline input and once as a
    # references entry — both with `common.plan_id == plan_id`, producing
    # an ambiguous plan that Spark Connect 3.5+ rejects.
    plan_ids = Map.put_new(plan_ids, plan_id, plan_id)
    {inner, plan_ids, refs, counter} = rewrite_plan(inner, plan_ids, refs, counter)
    {{:plan_id, plan_id, inner}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:range, _start, _end, _step, _num_partitions} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan({:local_relation, _data, _schema} = plan, plan_ids, refs, counter),
    do: {plan, plan_ids, refs, counter}

  defp rewrite_plan({:cached_local_relation, _hash} = plan, plan_ids, refs, counter),
    do: {plan, plan_ids, refs, counter}

  defp rewrite_plan({:cached_remote_relation, relation_id} = plan, plan_ids, refs, counter)
       when is_binary(relation_id),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:chunked_cached_local_relation, _data_hashes, _schema_hash} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan({:to_schema, child_plan, schema}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:to_schema, child_plan, schema}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:limit, child_plan, n}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:limit, child_plan, n}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:read_named_table, _table_name, _options} = plan, plan_ids, refs, counter),
    do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:read_data_source, _format, _paths, _schema, _options} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:read_data_source, _format, _paths, _schema, _options, _predicates} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:read_named_table_streaming, _table_name, _options} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:read_data_source_streaming, _format, _paths, _schema, _options} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:read_data_source_streaming, _format, _paths, _schema, _options, _source_name} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan(
         {:relation_changes, _table_name, _options, _is_streaming} = plan,
         plan_ids,
         refs,
         counter
       ),
       do: {plan, plan_ids, refs, counter}

  defp rewrite_plan({:project, child_plan, expressions}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {expressions, plan_ids, refs, counter} =
      rewrite_expr_list(expressions, plan_ids, refs, counter)

    {{:project, child_plan, expressions}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:filter, child_plan, condition}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {condition, plan_ids, refs, counter} = rewrite_expr(condition, plan_ids, refs, counter)
    {{:filter, child_plan, condition}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:sort, child_plan, sort_orders}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {sort_orders, plan_ids, refs, counter} =
      rewrite_sort_orders(sort_orders, plan_ids, refs, counter)

    {{:sort, child_plan, sort_orders}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:sort, child_plan, sort_orders, is_global}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {sort_orders, plan_ids, refs, counter} =
      rewrite_sort_orders(sort_orders, plan_ids, refs, counter)

    {{:sort, child_plan, sort_orders, is_global}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:with_columns, child_plan, aliases}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {aliases, plan_ids, refs, counter} = rewrite_aliases(aliases, plan_ids, refs, counter)
    {{:with_columns, child_plan, aliases}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:drop, child_plan, column_names}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:drop, child_plan, column_names}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:drop, child_plan, column_names, col_exprs}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {col_exprs, plan_ids, refs, counter} = rewrite_expr_list(col_exprs, plan_ids, refs, counter)
    {{:drop, child_plan, column_names, col_exprs}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:show_string, child_plan, num_rows, truncate, vertical},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:show_string, child_plan, num_rows, truncate, vertical}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:aggregate, child_plan, group_type, grouping_exprs, agg_exprs},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {grouping_exprs, plan_ids, refs, counter} =
      rewrite_expr_list(grouping_exprs, plan_ids, refs, counter)

    {agg_exprs, plan_ids, refs, counter} = rewrite_expr_list(agg_exprs, plan_ids, refs, counter)
    {{:aggregate, child_plan, group_type, grouping_exprs, agg_exprs}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:aggregate, child_plan, :pivot, grouping_exprs, agg_exprs, pivot_col, pivot_values},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {grouping_exprs, plan_ids, refs, counter} =
      rewrite_expr_list(grouping_exprs, plan_ids, refs, counter)

    {agg_exprs, plan_ids, refs, counter} = rewrite_expr_list(agg_exprs, plan_ids, refs, counter)
    {pivot_col, plan_ids, refs, counter} = rewrite_expr(pivot_col, plan_ids, refs, counter)

    {{:aggregate, child_plan, :pivot, grouping_exprs, agg_exprs, pivot_col, pivot_values},
     plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:aggregate, child_plan, :grouping_sets, grouping_exprs, agg_exprs, grouping_sets},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {grouping_exprs, plan_ids, refs, counter} =
      rewrite_expr_list(grouping_exprs, plan_ids, refs, counter)

    {agg_exprs, plan_ids, refs, counter} = rewrite_expr_list(agg_exprs, plan_ids, refs, counter)

    {grouping_sets, plan_ids, refs, counter} =
      Enum.reduce(grouping_sets, {[], plan_ids, refs, counter}, fn set,
                                                                   {sets_acc, plan_ids, refs,
                                                                    counter} ->
        {set, plan_ids, refs, counter} = rewrite_expr_list(set, plan_ids, refs, counter)
        {[set | sets_acc], plan_ids, refs, counter}
      end)

    grouping_sets = Enum.reverse(grouping_sets)

    {{:aggregate, child_plan, :grouping_sets, grouping_exprs, agg_exprs, grouping_sets}, plan_ids,
     refs, counter}
  end

  defp rewrite_plan(
         {:join, left_plan, right_plan, join_condition, join_type, using_columns},
         plan_ids,
         refs,
         counter
       ) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)

    {join_condition, plan_ids, refs, counter} =
      case join_condition do
        nil -> {nil, plan_ids, refs, counter}
        expr -> rewrite_expr(expr, plan_ids, refs, counter)
      end

    {{:join, left_plan, right_plan, join_condition, join_type, using_columns}, plan_ids, refs,
     counter}
  end

  defp rewrite_plan(
         {:deduplicate, child_plan, column_names, all_columns} = _plan,
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:deduplicate, child_plan, column_names, all_columns}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:deduplicate, child_plan, column_names, all_columns, within_watermark},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {{:deduplicate, child_plan, column_names, all_columns, within_watermark}, plan_ids, refs,
     counter}
  end

  defp rewrite_plan(
         {:set_operation, left_plan, right_plan, op_type, is_all},
         plan_ids,
         refs,
         counter
       ) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)
    {{:set_operation, left_plan, right_plan, op_type, is_all}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:set_operation, left_plan, right_plan, op_type, is_all, opts},
         plan_ids,
         refs,
         counter
       ) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)
    {{:set_operation, left_plan, right_plan, op_type, is_all, opts}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:offset, child_plan, n}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:offset, child_plan, n}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:tail, child_plan, n}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:tail, child_plan, n}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:to_df, child_plan, column_names}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:to_df, child_plan, column_names}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:with_columns_renamed, child_plan, renames}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:with_columns_renamed, child_plan, renames}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:repartition, child_plan, num_partitions, shuffle}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:repartition, child_plan, num_partitions, shuffle}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:repartition_by_expression, child_plan, exprs, num_partitions},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {exprs, plan_ids, refs, counter} = rewrite_expr_list(exprs, plan_ids, refs, counter)
    {{:repartition_by_expression, child_plan, exprs, num_partitions}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:parse, child_plan, format, schema, options},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:parse, child_plan, format, schema, options}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:sample, child_plan, lower, upper, with_replacement, seed, deterministic},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {{:sample, child_plan, lower, upper, with_replacement, seed, deterministic}, plan_ids, refs,
     counter}
  end

  defp rewrite_plan({:hint, child_plan, name, parameters}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {parameters, plan_ids, refs, counter} = rewrite_expr_list(parameters, plan_ids, refs, counter)
    {{:hint, child_plan, name, parameters}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:unpivot, child_plan, ids, values, variable_column_name, value_column_name},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {ids, plan_ids, refs, counter} = rewrite_expr_list(ids, plan_ids, refs, counter)

    {values, plan_ids, refs, counter} =
      case values do
        nil -> {nil, plan_ids, refs, counter}
        vals -> rewrite_expr_list(vals, plan_ids, refs, counter)
      end

    {{:unpivot, child_plan, ids, values, variable_column_name, value_column_name}, plan_ids, refs,
     counter}
  end

  defp rewrite_plan({:transpose, child_plan, index_columns}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {index_columns, plan_ids, refs, counter} =
      rewrite_expr_list(index_columns, plan_ids, refs, counter)

    {{:transpose, child_plan, index_columns}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:html_string, child_plan, num_rows, truncate}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:html_string, child_plan, num_rows, truncate}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:with_watermark, child_plan, event_time, delay_threshold},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:with_watermark, child_plan, event_time, delay_threshold}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:subquery_alias, child_plan, alias_name}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:subquery_alias, child_plan, alias_name}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:zip, left_plan, right_plan}, plan_ids, refs, counter) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)
    {{:zip, left_plan, right_plan}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:nearest_by_join, left_plan, right_plan, ranking_expression, num_results, join_type,
          mode, direction},
         plan_ids,
         refs,
         counter
       ) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)

    {ranking_expression, plan_ids, refs, counter} =
      rewrite_expr(ranking_expression, plan_ids, refs, counter)

    {{:nearest_by_join, left_plan, right_plan, ranking_expression, num_results, join_type, mode,
      direction}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:as_of_join, left_plan, right_plan, left_as_of, right_as_of, join_expr, using_columns,
          join_type, tolerance, allow_exact_matches, direction},
         plan_ids,
         refs,
         counter
       ) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)

    {left_as_of, plan_ids, refs, counter} = rewrite_expr(left_as_of, plan_ids, refs, counter)
    {right_as_of, plan_ids, refs, counter} = rewrite_expr(right_as_of, plan_ids, refs, counter)
    {join_expr, plan_ids, refs, counter} = rewrite_expr(join_expr, plan_ids, refs, counter)
    {tolerance, plan_ids, refs, counter} = rewrite_expr(tolerance, plan_ids, refs, counter)

    {{:as_of_join, left_plan, right_plan, left_as_of, right_as_of, join_expr, using_columns,
      join_type, tolerance, allow_exact_matches, direction}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:lateral_join, left_plan, right_plan, join_condition, join_type},
         plan_ids,
         refs,
         counter
       ) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)

    {join_condition, plan_ids, refs, counter} =
      rewrite_expr(join_condition, plan_ids, refs, counter)

    {{:lateral_join, left_plan, right_plan, join_condition, join_type}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:collect_metrics, child_plan, name, metrics}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {metrics, plan_ids, refs, counter} = rewrite_expr_list(metrics, plan_ids, refs, counter)
    {{:collect_metrics, child_plan, name, metrics}, plan_ids, refs, counter}
  end

  # ── NA operations ──

  defp rewrite_plan({:na_fill, child_plan, cols, values}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:na_fill, child_plan, cols, values}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:na_drop, child_plan, cols, min_non_nulls}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:na_drop, child_plan, cols, min_non_nulls}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:na_replace, child_plan, cols, replacements}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:na_replace, child_plan, cols, replacements}, plan_ids, refs, counter}
  end

  # ── Stat operations ──

  defp rewrite_plan({:stat_describe, child_plan, cols}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_describe, child_plan, cols}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:stat_summary, child_plan, statistics}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_summary, child_plan, statistics}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:stat_corr, child_plan, col1, col2, method}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_corr, child_plan, col1, col2, method}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:stat_cov, child_plan, col1, col2}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_cov, child_plan, col1, col2}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:stat_crosstab, child_plan, col1, col2}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_crosstab, child_plan, col1, col2}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:stat_freq_items, child_plan, cols, support}, plan_ids, refs, counter) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_freq_items, child_plan, cols, support}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:stat_approx_quantile, child_plan, cols, probs, rel_error},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:stat_approx_quantile, child_plan, cols, probs, rel_error}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:stat_sample_by, child_plan, col_expr, fractions, seed},
         plan_ids,
         refs,
         counter
       ) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {col_expr, plan_ids, refs, counter} = rewrite_expr(col_expr, plan_ids, refs, counter)
    {{:stat_sample_by, child_plan, col_expr, fractions, seed}, plan_ids, refs, counter}
  end

  # ── MapPartitions / GroupMap / CoGroupMap ──
  # Mirror the encode_relation/2 shapes (FABLE-34) so these reach the server
  # instead of raising "unsupported plan tuple". Recurse into child plans and
  # the grouping / sorting expression lists carried in `opts` so cross-DataFrame
  # references nested in them get hoisted into with_relations.references.

  defp rewrite_plan({:map_partitions, child_plan, func, opts}, plan_ids, refs, counter)
       when is_list(opts) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)
    {{:map_partitions, child_plan, func, opts}, plan_ids, refs, counter}
  end

  defp rewrite_plan({:group_map, child_plan, grouping_exprs, func, opts}, plan_ids, refs, counter)
       when is_list(grouping_exprs) and is_list(opts) do
    {child_plan, plan_ids, refs, counter} = rewrite_plan(child_plan, plan_ids, refs, counter)

    {grouping_exprs, plan_ids, refs, counter} =
      rewrite_expr_list(grouping_exprs, plan_ids, refs, counter)

    {opts, plan_ids, refs, counter} = rewrite_group_map_opts(opts, plan_ids, refs, counter)
    {{:group_map, child_plan, grouping_exprs, func, opts}, plan_ids, refs, counter}
  end

  defp rewrite_plan(
         {:co_group_map, left_plan, left_grouping, right_plan, right_grouping, func, opts},
         plan_ids,
         refs,
         counter
       )
       when is_list(left_grouping) and is_list(right_grouping) and is_list(opts) do
    {left_plan, plan_ids, refs, counter} = rewrite_plan(left_plan, plan_ids, refs, counter)
    {right_plan, plan_ids, refs, counter} = rewrite_plan(right_plan, plan_ids, refs, counter)

    {left_grouping, plan_ids, refs, counter} =
      rewrite_expr_list(left_grouping, plan_ids, refs, counter)

    {right_grouping, plan_ids, refs, counter} =
      rewrite_expr_list(right_grouping, plan_ids, refs, counter)

    {opts, plan_ids, refs, counter} = rewrite_co_group_map_opts(opts, plan_ids, refs, counter)

    {{:co_group_map, left_plan, left_grouping, right_plan, right_grouping, func, opts}, plan_ids,
     refs, counter}
  end

  # ── Catalog / TVF / UDTF (leaf nodes — no child plan) ──

  defp rewrite_plan({:catalog, _} = plan, plan_ids, refs, counter),
    do: {plan, plan_ids, refs, counter}

  defp rewrite_plan({:table_valued_function, name, args}, plan_ids, refs, counter) do
    {args, plan_ids, refs, counter} = rewrite_expr_list(args, plan_ids, refs, counter)
    {{:table_valued_function, name, args}, plan_ids, refs, counter}
  end

  # Rewrite args like {:table_valued_function, ...} does (FABLE-34); previously
  # the args passed through unrewritten, so references in UDTF arguments were
  # never hoisted.
  defp rewrite_plan(
         {:inline_udtf, name, args, command, return_type, eval_type, python_ver, deterministic},
         plan_ids,
         refs,
         counter
       ) do
    {args, plan_ids, refs, counter} = rewrite_expr_list(args, plan_ids, refs, counter)

    {{:inline_udtf, name, args, command, return_type, eval_type, python_ver, deterministic},
     plan_ids, refs, counter}
  end

  defp rewrite_plan(other, _plan_ids, _refs, _counter) do
    raise ArgumentError, "unsupported plan tuple: #{inspect(other)}"
  end

  defp rewrite_args(nil, plan_ids, refs, counter), do: {nil, plan_ids, refs, counter}

  # A list is always positional SQL args (mirrors `encode_sql_relation/2`): treat
  # each element as a standalone expression. We must not collapse a keyword-looking
  # list into named args — `[{:lit, 1}]` is a positional expression tuple, not the
  # named arg "lit" => 1 (FABLE-35).
  defp rewrite_args(args, plan_ids, refs, counter) when is_list(args) do
    rewrite_expr_list(args, plan_ids, refs, counter)
  end

  defp rewrite_args(args, plan_ids, refs, counter) when is_map(args) do
    {new_args, {plan_ids, refs, counter}} =
      Enum.map_reduce(args, {plan_ids, refs, counter}, fn {key, value}, {ids, acc, ctr} ->
        {updated, ids, acc, ctr} = rewrite_expr(value, ids, acc, ctr)
        {{key, updated}, {ids, acc, ctr}}
      end)

    {Map.new(new_args), plan_ids, refs, counter}
  end

  # Rewrite the expression-list and nested-plan options carried by a GroupMap
  # tuple (see encode_relation/2 for the option keys). Keys not present are left
  # untouched.
  defp rewrite_group_map_opts(opts, plan_ids, refs, counter) do
    {opts, plan_ids, refs, counter} =
      rewrite_opt_plan(opts, :initial_input, plan_ids, refs, counter)

    {opts, plan_ids, refs, counter} =
      rewrite_opt_expr_list(opts, :sorting_expressions, plan_ids, refs, counter)

    rewrite_opt_expr_list(opts, :initial_grouping_expressions, plan_ids, refs, counter)
  end

  defp rewrite_co_group_map_opts(opts, plan_ids, refs, counter) do
    {opts, plan_ids, refs, counter} =
      rewrite_opt_expr_list(opts, :input_sorting_expressions, plan_ids, refs, counter)

    rewrite_opt_expr_list(opts, :other_sorting_expressions, plan_ids, refs, counter)
  end

  defp rewrite_opt_plan(opts, key, plan_ids, refs, counter) do
    case Keyword.get(opts, key) do
      nil ->
        {opts, plan_ids, refs, counter}

      plan ->
        {plan, plan_ids, refs, counter} = rewrite_plan(plan, plan_ids, refs, counter)
        {Keyword.put(opts, key, plan), plan_ids, refs, counter}
    end
  end

  defp rewrite_opt_expr_list(opts, key, plan_ids, refs, counter) do
    case Keyword.get(opts, key) do
      exprs when is_list(exprs) ->
        {exprs, plan_ids, refs, counter} = rewrite_expr_list(exprs, plan_ids, refs, counter)
        {Keyword.put(opts, key, exprs), plan_ids, refs, counter}

      _ ->
        {opts, plan_ids, refs, counter}
    end
  end

  defp rewrite_expr_list(exprs, plan_ids, refs, counter) do
    {updated, {plan_ids, refs, counter}} =
      Enum.map_reduce(exprs, {plan_ids, refs, counter}, fn expr, {ids, acc, ctr} ->
        {updated_expr, ids, acc, ctr} = rewrite_expr(expr, ids, acc, ctr)
        {updated_expr, {ids, acc, ctr}}
      end)

    {updated, plan_ids, refs, counter}
  end

  defp rewrite_aliases(aliases, plan_ids, refs, counter) do
    {updated, {plan_ids, refs, counter}} =
      Enum.map_reduce(aliases, {plan_ids, refs, counter}, fn alias_item, {ids, acc, ctr} ->
        {alias_item, ids, acc, ctr} = rewrite_alias(alias_item, ids, acc, ctr)
        {alias_item, {ids, acc, ctr}}
      end)

    {updated, plan_ids, refs, counter}
  end

  defp rewrite_alias({:alias, expr, name}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:alias, expr, name}, plan_ids, refs, counter}
  end

  defp rewrite_alias({:alias, expr, name, metadata}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:alias, expr, name, metadata}, plan_ids, refs, counter}
  end

  defp rewrite_sort_orders(sort_orders, plan_ids, refs, counter) do
    {updated, {plan_ids, refs, counter}} =
      Enum.map_reduce(sort_orders, {plan_ids, refs, counter}, fn sort_order, {ids, acc, ctr} ->
        {sort_order, ids, acc, ctr} = rewrite_sort_order(sort_order, ids, acc, ctr)
        {sort_order, {ids, acc, ctr}}
      end)

    {updated, plan_ids, refs, counter}
  end

  defp rewrite_sort_order({:sort_order, expr, direction, null_ordering}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:sort_order, expr, direction, null_ordering}, plan_ids, refs, counter}
  end

  defp rewrite_sort_order(other, plan_ids, refs, counter) do
    {other, plan_ids, refs, counter}
  end

  defp rewrite_expr(%Column{expr: expr}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {%Column{expr: expr}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:col, _} = expr, plan_ids, refs, counter),
    do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:col, name, plan_id} = expr, plan_ids, refs, counter)
       when is_binary(name) and is_integer(plan_id),
       do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:col, name, referenced_plan}, plan_ids, refs, counter)
       when is_binary(name) do
    {plan_ids, refs, plan_id, counter} = ensure_plan_id(referenced_plan, plan_ids, refs, counter)
    {{:col, name, plan_id}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:lit, _} = expr, plan_ids, refs, counter),
    do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:expr, _} = expr, plan_ids, refs, counter),
    do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:star} = expr, plan_ids, refs, counter), do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:star, _} = expr, plan_ids, refs, counter),
    do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:star, target, plan_id} = expr, plan_ids, refs, counter)
       when (is_binary(target) or is_nil(target)) and is_integer(plan_id),
       do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:star, target, referenced_plan}, plan_ids, refs, counter)
       when is_binary(target) or is_nil(target) do
    {plan_ids, refs, plan_id, counter} = ensure_plan_id(referenced_plan, plan_ids, refs, counter)
    {{:star, target, plan_id}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:metadata_col, name, plan_id} = expr, plan_ids, refs, counter)
       when is_binary(name) and is_integer(plan_id),
       do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:metadata_col, name, referenced_plan}, plan_ids, refs, counter)
       when is_binary(name) do
    {plan_ids, refs, plan_id, counter} = ensure_plan_id(referenced_plan, plan_ids, refs, counter)
    {{:metadata_col, name, plan_id}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:col_regex, name, plan_id} = expr, plan_ids, refs, counter)
       when is_binary(name) and is_integer(plan_id),
       do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:col_regex, name, referenced_plan}, plan_ids, refs, counter)
       when is_binary(name) do
    {plan_ids, refs, plan_id, counter} = ensure_plan_id(referenced_plan, plan_ids, refs, counter)
    {{:col_regex, name, plan_id}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:fn, name, args, is_distinct}, plan_ids, refs, counter) do
    {args, plan_ids, refs, counter} = rewrite_expr_list(args, plan_ids, refs, counter)
    {{:fn, name, args, is_distinct}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:call_function, name, args}, plan_ids, refs, counter) do
    {args, plan_ids, refs, counter} = rewrite_expr_list(args, plan_ids, refs, counter)
    {{:call_function, name, args}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:named_arg, key, value}, plan_ids, refs, counter) do
    {value, plan_ids, refs, counter} = rewrite_expr(value, plan_ids, refs, counter)
    {{:named_arg, key, value}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:sort_order, _, _, _} = expr, plan_ids, refs, counter) do
    rewrite_sort_order(expr, plan_ids, refs, counter)
  end

  defp rewrite_expr({:alias, expr, name}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:alias, expr, name}, plan_ids, refs, counter}
  end

  # Column.alias_/3 with `metadata:` produces a 4-tuple. PySpark collects
  # subquery / cross-DataFrame references through an alias regardless of metadata
  # (plan.py:162-177; expressions.py:223-225), so we must recurse into the inner
  # expression here too — otherwise a subquery or cross-DF reference nested under
  # a metadata alias is never hoisted into with_relations.references and the
  # server reports "plan not found" (FABLE-08).
  defp rewrite_expr({:alias, expr, name, metadata}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:alias, expr, name, metadata}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:cast, expr, type_str}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:cast, expr, type_str}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:cast, expr, type_str, mode}, plan_ids, refs, counter) do
    {expr, plan_ids, refs, counter} = rewrite_expr(expr, plan_ids, refs, counter)
    {{:cast, expr, type_str, mode}, plan_ids, refs, counter}
  end

  defp rewrite_expr(
         {:window, fn_expr, partition_spec, order_spec, frame_spec},
         plan_ids,
         refs,
         counter
       ) do
    {fn_expr, plan_ids, refs, counter} = rewrite_expr(fn_expr, plan_ids, refs, counter)

    {partition_spec, plan_ids, refs, counter} =
      rewrite_expr_list(partition_spec, plan_ids, refs, counter)

    {order_spec, plan_ids, refs, counter} =
      rewrite_sort_orders(order_spec, plan_ids, refs, counter)

    {{:window, fn_expr, partition_spec, order_spec, frame_spec}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:unresolved_extract_value, child, extraction}, plan_ids, refs, counter) do
    {child, plan_ids, refs, counter} = rewrite_expr(child, plan_ids, refs, counter)
    {extraction, plan_ids, refs, counter} = rewrite_expr(extraction, plan_ids, refs, counter)
    {{:unresolved_extract_value, child, extraction}, plan_ids, refs, counter}
  end

  defp rewrite_expr(
         {:update_fields, struct_expr, field_name, value_expr},
         plan_ids,
         refs,
         counter
       )
       when is_binary(field_name) do
    {struct_expr, plan_ids, refs, counter} =
      rewrite_expr(struct_expr, plan_ids, refs, counter)

    {value_expr, plan_ids, refs, counter} =
      case value_expr do
        nil -> {nil, plan_ids, refs, counter}
        _ -> rewrite_expr(value_expr, plan_ids, refs, counter)
      end

    {{:update_fields, struct_expr, field_name, value_expr}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:lambda, body, variables}, plan_ids, refs, counter) do
    {body, plan_ids, refs, counter} = rewrite_expr(body, plan_ids, refs, counter)
    {{:lambda, body, variables}, plan_ids, refs, counter}
  end

  defp rewrite_expr({:lambda_var, _name} = expr, plan_ids, refs, counter),
    do: {expr, plan_ids, refs, counter}

  defp rewrite_expr({:outer, child}, plan_ids, refs, counter) do
    rewrite_expr(child, plan_ids, refs, counter)
  end

  # T-29(a): `DataFrame.direct_shuffle_partition_id/2` wraps an arbitrary column
  # expression, which may reference a column of *another* DataFrame. Without this
  # clause the child was left untouched, so the referenced plan was never hoisted
  # into `with_relations.references` and the server reported "plan not found".
  defp rewrite_expr({:direct_shuffle_partition_id, child}, plan_ids, refs, counter) do
    {child, plan_ids, refs, counter} = rewrite_expr(child, plan_ids, refs, counter)
    {{:direct_shuffle_partition_id, child}, plan_ids, refs, counter}
  end

  # Idempotency clause: when a subquery has already been rewritten (its third
  # element is an integer plan_id), leave it alone. Re-entrance happens via
  # `attach_with_relations/2` inside `encode_relation({:plan_id, _, _})`.
  defp rewrite_expr({:subquery, _type, plan_id, opts} = expr, plan_ids, refs, counter)
       when is_integer(plan_id) and is_list(opts) do
    {opts, plan_ids, refs, counter} = rewrite_subquery_opts(opts, plan_ids, refs, counter)
    {put_elem(expr, 3, opts), plan_ids, refs, counter}
  end

  defp rewrite_expr({:subquery, subquery_type, referenced_plan, opts}, plan_ids, refs, counter)
       when is_list(opts) do
    {plan_ids, refs, plan_id, counter} = ensure_plan_id(referenced_plan, plan_ids, refs, counter)
    {opts, plan_ids, refs, counter} = rewrite_subquery_opts(opts, plan_ids, refs, counter)
    {{:subquery, subquery_type, plan_id, opts}, plan_ids, refs, counter}
  end

  defp rewrite_expr(value, plan_ids, refs, counter), do: {value, plan_ids, refs, counter}

  defp rewrite_subquery_opts(opts, plan_ids, refs, counter) do
    {opts, plan_ids, refs, counter} =
      case Keyword.get(opts, :table_arg_options) do
        nil ->
          {opts, plan_ids, refs, counter}

        table_opts ->
          {table_opts, plan_ids, refs, counter} =
            rewrite_table_arg_options(table_opts, plan_ids, refs, counter)

          {Keyword.put(opts, :table_arg_options, table_opts), plan_ids, refs, counter}
      end

    case Keyword.get(opts, :in_values) do
      nil ->
        {opts, plan_ids, refs, counter}

      values ->
        {values, plan_ids, refs, counter} = rewrite_expr_list(values, plan_ids, refs, counter)
        {Keyword.put(opts, :in_values, values), plan_ids, refs, counter}
    end
  end

  defp ensure_plan_id(referenced_plan, plan_ids, refs, counter) do
    case extract_explicit_referenced_plan_id(referenced_plan) do
      {:ok, plan_id, explicit_plan} ->
        # Wrap the referenced plan so when encode_relation re-encodes it as a
        # with_relations.references entry it preserves the stable plan_id
        # rather than allocating a fresh counter id.
        wrapped = {:plan_id, plan_id, explicit_plan}
        ensure_referenced_plan_id(plan_id, wrapped, plan_ids, refs, counter)

      :error ->
        normalized_plan = normalize_referenced_plan(referenced_plan)

        case find_existing_plan_id(refs, normalized_plan) do
          {:ok, existing_plan_id} ->
            {plan_ids, refs, existing_plan_id, counter}

          :error ->
            {plan_id, counter} = next_id(counter)
            plan_ref = {:plan_id, plan_id, normalized_plan}
            ensure_referenced_plan_id(plan_id, plan_ref, plan_ids, refs, counter)
        end
    end
  end

  defp ensure_referenced_plan_id(plan_id, referenced_plan, plan_ids, refs, counter) do
    case Map.fetch(plan_ids, plan_id) do
      {:ok, existing} ->
        {plan_ids, refs, existing, counter}

      :error ->
        plan_ids = Map.put(plan_ids, plan_id, plan_id)
        refs = [%{id: plan_id, plan: referenced_plan} | refs]
        {plan_ids, refs, plan_id, counter}
    end
  end

  # Linear scan over refs comparing normalized plan terms. Only reachable for
  # the raw-tuple branch of `ensure_plan_id` (no stable id wrapper); every
  # DataFrame-constructed plan short-circuits via
  # `extract_explicit_referenced_plan_id` and never touches this path. If a
  # future change makes raw-tuple references common, swap to an indexed lookup
  # — current usage is O(refs) per dedup but refs lists stay small in practice.
  defp find_existing_plan_id(refs, normalized_plan) do
    case Enum.find(refs, fn %{plan: plan} ->
           normalize_referenced_plan(plan) == normalized_plan
         end) do
      %{id: plan_id} -> {:ok, plan_id}
      nil -> :error
    end
  end

  # Only `{:plan_id, id, plan}` has a producer (`PlanIds.wrap/2` via every
  # DataFrame constructor) — the map and 2-tuple forms accepted earlier
  # had no callers in lib/. Tightened to the 3-tuple shape in PR #40
  # review; if a future caller needs an alternate shape, normalize to
  # this form first.
  defp extract_explicit_referenced_plan_id({:plan_id, plan_id, plan}) when is_integer(plan_id),
    do: {:ok, plan_id, plan}

  defp extract_explicit_referenced_plan_id(_), do: :error

  defp normalize_referenced_plan({:plan_id, _plan_id, plan}), do: plan
  defp normalize_referenced_plan(plan), do: plan

  defp rewrite_table_arg_options(table_opts, plan_ids, refs, counter) do
    {partition_spec, plan_ids, refs, counter} =
      rewrite_expr_list(Keyword.get(table_opts, :partition_spec, []), plan_ids, refs, counter)

    {order_spec, plan_ids, refs, counter} =
      rewrite_sort_orders(Keyword.get(table_opts, :order_spec, []), plan_ids, refs, counter)

    table_opts =
      table_opts
      |> Keyword.put(:partition_spec, partition_spec)
      |> Keyword.put(:order_spec, order_spec)

    {table_opts, plan_ids, refs, counter}
  end

  defp extract_referenced_plan_id(%{plan_id: plan_id, plan: plan}) when is_integer(plan_id) do
    {plan_id, plan}
  end

  defp extract_referenced_plan_id({plan_id, plan}) when is_integer(plan_id) do
    {plan_id, plan}
  end

  defp extract_referenced_plan_id({:plan_id, plan_id, plan}) when is_integer(plan_id) do
    {plan_id, plan}
  end

  defp extract_referenced_plan_id(plan) do
    raise ArgumentError,
          "subquery expression requires an explicit plan_id reference when encoded standalone. " <>
            "Wrap as {:plan_id, id, plan} (or %{plan_id: id, plan: plan}), " <>
            "or encode the containing plan via PlanEncoder.encode/2. " <>
            "Got: #{inspect(plan)}"
  end

  defp encode_literal_expression(value) do
    %Expression{expr_type: {:literal, encode_literal(value)}}
  end

  defp encode_cast_to_type(type) when is_binary(type), do: {:type_str, type}
  defp encode_cast_to_type(%DataType{} = type), do: {:type, type}

  # T-29(b): SQL arguments accept anything `encode_expression/1` understands.
  # Enumerating a subset here silently reinterpreted valid expression tuples
  # (e.g. `{:call_function, ...}`, `{:named_arg, ...}`, `{:outer, ...}`,
  # `{:direct_shuffle_partition_id, ...}`, `{:update_fields, ...}`,
  # `{:alias, expr, name, metadata}`) as opaque *literals*. Mirrors PySpark,
  # where any `Column`/`Expression` argument is serialized via its own
  # `to_plan` and only non-expressions become literals (plan.py SQL command).
  @sql_argument_expression_tags %{
    col: [2, 3],
    metadata_col: [2, 3],
    col_regex: [2, 3],
    lit: [2],
    expr: [2],
    fn: [4],
    call_function: [3],
    named_arg: [3],
    alias: [3, 4],
    cast: [3, 4],
    window: [5],
    unresolved_extract_value: [3],
    update_fields: [4],
    lambda: [3],
    lambda_var: [2],
    sort_order: [4],
    star: [1, 2, 3],
    direct_shuffle_partition_id: [2],
    outer: [2],
    subquery: [4]
  }

  defp encode_sql_argument(%Column{expr: expr}) do
    encode_expression(expr)
  end

  defp encode_sql_argument(expr) when is_tuple(expr) and tuple_size(expr) > 0 do
    tag = elem(expr, 0)

    if is_atom(tag) and tuple_size(expr) in Map.get(@sql_argument_expression_tags, tag, []) do
      encode_expression(expr)
    else
      encode_literal_expression(expr)
    end
  end

  defp encode_sql_argument(value), do: encode_literal_expression(value)

  # PySpark keeps positional (`args`) and named (`named_args`) parameter channels
  # structurally separate (plan.py:1442-1480): a list is always positional, a map
  # is always named. We must NOT infer "named" from a list that happens to look
  # like a keyword list — `SparkEx.sql(s, "SELECT ?", args: [{:lit, 1}])` passes a
  # positional expression tuple, and `Keyword.keyword?/1` would wrongly treat it as
  # the named arg "lit" => 1.
  defp encode_sql_relation(query, args) do
    cond do
      is_map(args) and not is_struct(args) and map_size(args) > 0 ->
        named = encode_sql_named_arguments(args)
        %SQL{query: query, named_arguments: named, args: extract_legacy_named_args(named)}

      is_list(args) and args != [] ->
        pos = Enum.map(args, &encode_sql_argument/1)
        %SQL{query: query, pos_arguments: pos, pos_args: extract_legacy_pos_args(pos)}

      true ->
        %SQL{query: query}
    end
  end

  defp encode_sql_named_arguments(args) do
    Enum.into(args, %{}, fn {k, v} ->
      {to_string(k), encode_sql_argument(v)}
    end)
  end

  defp extract_legacy_named_args(named_arguments) do
    Enum.reduce_while(named_arguments, %{}, fn
      {key, %Expression{expr_type: {:literal, literal}}}, acc ->
        {:cont, Map.put(acc, key, literal)}

      {_key, _expr}, _acc ->
        {:halt, :non_literal}
    end)
    |> case do
      :non_literal -> %{}
      literals -> literals
    end
  end

  defp extract_legacy_pos_args(pos_arguments) do
    Enum.reduce_while(pos_arguments, [], fn
      %Expression{expr_type: {:literal, literal}}, acc -> {:cont, [literal | acc]}
      _expr, _acc -> {:halt, :non_literal}
    end)
    |> case do
      :non_literal -> []
      literals -> Enum.reverse(literals)
    end
  end

  defp safe_rename_columns_map?(string_renames) do
    sources = Enum.map(string_renames, &elem(&1, 0))
    targets = Enum.map(string_renames, &elem(&1, 1))

    sources == Enum.uniq(sources) and
      MapSet.disjoint?(MapSet.new(sources), MapSet.new(targets))
  end

  defp encode_schema(%DataType{} = schema), do: schema

  defp encode_schema(schema) when is_binary(schema) do
    %DataType{kind: {:unparsed, %DataType.Unparsed{data_type_string: schema}}}
  end

  defp encode_schema({:struct, _} = schema) do
    SparkEx.Types.to_proto(schema)
  end

  defp validate_subquery_opts!(:table_arg, opts) when is_list(opts) do
    case Keyword.get(opts, :table_arg_options) do
      nil ->
        raise ArgumentError, "table_arg subquery requires :table_arg_options"

      _ ->
        :ok
    end
  end

  defp validate_subquery_opts!(:in, opts) when is_list(opts) do
    case Keyword.get(opts, :in_values) do
      nil ->
        raise ArgumentError, "in subquery requires :in_values"

      [] ->
        raise ArgumentError, "in subquery requires non-empty :in_values"

      _ ->
        :ok
    end
  end

  defp validate_subquery_opts!(type, opts) when is_list(opts) do
    if Keyword.get(opts, :table_arg_options) do
      raise ArgumentError, "#{type} subquery does not accept :table_arg_options"
    end

    :ok
  end

  # ── Catalog type encoding ──

  defp encode_catalog_type({:current_database}),
    do: {:current_database, %Spark.Connect.CurrentDatabase{}}

  defp encode_catalog_type({:set_current_database, db_name}),
    do: {:set_current_database, %Spark.Connect.SetCurrentDatabase{db_name: db_name}}

  defp encode_catalog_type({:list_databases, pattern}),
    do: {:list_databases, %Spark.Connect.ListDatabases{pattern: pattern}}

  defp encode_catalog_type({:current_catalog}),
    do: {:current_catalog, %Spark.Connect.CurrentCatalog{}}

  defp encode_catalog_type({:set_current_catalog, catalog_name}),
    do: {:set_current_catalog, %Spark.Connect.SetCurrentCatalog{catalog_name: catalog_name}}

  defp encode_catalog_type({:list_catalogs, pattern}),
    do: {:list_catalogs, %Spark.Connect.ListCatalogs{pattern: pattern}}

  defp encode_catalog_type({:list_tables, db_name, pattern}),
    do: {:list_tables, %Spark.Connect.ListTables{db_name: db_name, pattern: pattern}}

  defp encode_catalog_type({:get_table, table_name, db_name}),
    do: {:get_table, %Spark.Connect.GetTable{table_name: table_name, db_name: db_name}}

  defp encode_catalog_type({:table_exists, table_name, db_name}),
    do: {:table_exists, %Spark.Connect.TableExists{table_name: table_name, db_name: db_name}}

  defp encode_catalog_type({:list_functions, db_name, pattern}),
    do: {:list_functions, %Spark.Connect.ListFunctions{db_name: db_name, pattern: pattern}}

  defp encode_catalog_type({:get_function, function_name, db_name}),
    do:
      {:get_function, %Spark.Connect.GetFunction{function_name: function_name, db_name: db_name}}

  defp encode_catalog_type({:function_exists, function_name, db_name}),
    do:
      {:function_exists,
       %Spark.Connect.FunctionExists{function_name: function_name, db_name: db_name}}

  defp encode_catalog_type({:list_columns, table_name, db_name}),
    do: {:list_columns, %Spark.Connect.ListColumns{table_name: table_name, db_name: db_name}}

  defp encode_catalog_type({:get_database, db_name}),
    do: {:get_database, %Spark.Connect.GetDatabase{db_name: db_name}}

  defp encode_catalog_type({:database_exists, db_name}),
    do: {:database_exists, %Spark.Connect.DatabaseExists{db_name: db_name}}

  defp encode_catalog_type(
         {:create_table, table_name, path, source, description, schema, options}
       ),
       do:
         {:create_table,
          %Spark.Connect.CreateTable{
            table_name: table_name,
            path: path,
            source: source,
            description: description,
            schema: schema,
            options: options || %{}
          }}

  defp encode_catalog_type({:create_external_table, table_name, path, source, schema, options}),
    do:
      {:create_external_table,
       %Spark.Connect.CreateExternalTable{
         table_name: table_name,
         path: path,
         source: source,
         schema: schema,
         options: options || %{}
       }}

  defp encode_catalog_type({:drop_temp_view, view_name}),
    do: {:drop_temp_view, %Spark.Connect.DropTempView{view_name: view_name}}

  defp encode_catalog_type({:drop_global_temp_view, view_name}),
    do: {:drop_global_temp_view, %Spark.Connect.DropGlobalTempView{view_name: view_name}}

  defp encode_catalog_type({:recover_partitions, table_name}),
    do: {:recover_partitions, %Spark.Connect.RecoverPartitions{table_name: table_name}}

  defp encode_catalog_type({:is_cached, table_name}),
    do: {:is_cached, %Spark.Connect.IsCached{table_name: table_name}}

  defp encode_catalog_type({:cache_table, table_name, storage_level}),
    do:
      {:cache_table,
       %Spark.Connect.CacheTable{table_name: table_name, storage_level: storage_level}}

  defp encode_catalog_type({:uncache_table, table_name}),
    do: {:uncache_table, %Spark.Connect.UncacheTable{table_name: table_name}}

  defp encode_catalog_type({:clear_cache}),
    do: {:clear_cache, %Spark.Connect.ClearCache{}}

  defp encode_catalog_type({:refresh_table, table_name}),
    do: {:refresh_table, %Spark.Connect.RefreshTable{table_name: table_name}}

  defp encode_catalog_type({:refresh_by_path, path}),
    do: {:refresh_by_path, %Spark.Connect.RefreshByPath{path: path}}

  # These Catalog relations were introduced by Spark Connect 4.2.  Callers select
  # them explicitly in Catalog so older servers can continue to use SQL fallbacks.
  defp encode_catalog_type({:drop_table, table_name, if_exists, purge}),
    do:
      {:drop_table,
       %Spark.Connect.DropTable{table_name: table_name, if_exists: if_exists, purge: purge}}

  defp encode_catalog_type({:drop_view, view_name, if_exists}),
    do: {:drop_view, %Spark.Connect.DropView{view_name: view_name, if_exists: if_exists}}

  defp encode_catalog_type({:create_database, db_name, if_not_exists, properties}),
    do:
      {:create_database,
       %Spark.Connect.CreateDatabase{
         db_name: db_name,
         if_not_exists: if_not_exists,
         properties: properties || %{}
       }}

  defp encode_catalog_type({:drop_database, db_name, if_exists, cascade}),
    do:
      {:drop_database,
       %Spark.Connect.DropDatabase{db_name: db_name, if_exists: if_exists, cascade: cascade}}

  defp encode_catalog_type({:list_partitions, table_name}),
    do: {:list_partitions, %Spark.Connect.ListPartitions{table_name: table_name}}

  defp encode_catalog_type({:list_views, db_name, pattern}),
    do: {:list_views, %Spark.Connect.ListViews{db_name: db_name, pattern: pattern}}

  defp encode_catalog_type({:get_table_properties, table_name}),
    do: {:get_table_properties, %Spark.Connect.GetTableProperties{table_name: table_name}}

  defp encode_catalog_type({:get_create_table_string, table_name, as_serde}),
    do:
      {:get_create_table_string,
       %Spark.Connect.GetCreateTableString{table_name: table_name, as_serde: as_serde}}

  defp encode_catalog_type({:truncate_table, table_name}),
    do: {:truncate_table, %Spark.Connect.TruncateTable{table_name: table_name}}

  defp encode_catalog_type({:analyze_table, table_name, no_scan}),
    do: {:analyze_table, %Spark.Connect.AnalyzeTable{table_name: table_name, no_scan: no_scan}}

  # PySpark's NAFill._convert_value always uses long for ints (not integer)
  # because the Spark server only accepts Long/Double/String/Boolean in NAFill values.
  defp encode_na_literal(true), do: %Expression.Literal{literal_type: {:boolean, true}}
  defp encode_na_literal(false), do: %Expression.Literal{literal_type: {:boolean, false}}
  defp encode_na_literal(v) when is_integer(v), do: %Expression.Literal{literal_type: {:long, v}}
  defp encode_na_literal(v) when is_float(v), do: %Expression.Literal{literal_type: {:double, v}}
  defp encode_na_literal(v) when is_binary(v), do: %Expression.Literal{literal_type: {:string, v}}

  # PySpark's NAReplace._convert_int_to_float converts all integer keys/values to float
  defp encode_na_replace_literal(nil),
    do: %Expression.Literal{
      literal_type:
        {:null, %Spark.Connect.DataType{kind: {:null, %Spark.Connect.DataType.NULL{}}}}
    }

  defp encode_na_replace_literal(true), do: %Expression.Literal{literal_type: {:boolean, true}}
  defp encode_na_replace_literal(false), do: %Expression.Literal{literal_type: {:boolean, false}}

  defp encode_na_replace_literal(v) when is_integer(v),
    do: %Expression.Literal{literal_type: {:double, v / 1}}

  defp encode_na_replace_literal(v) when is_float(v),
    do: %Expression.Literal{literal_type: {:double, v}}

  defp encode_na_replace_literal(v) when is_binary(v),
    do: %Expression.Literal{literal_type: {:string, v}}

  defp encode_literal(nil),
    do: %Expression.Literal{
      literal_type:
        {:null, %Spark.Connect.DataType{kind: {:null, %Spark.Connect.DataType.NULL{}}}}
    }

  defp encode_literal(true), do: %Expression.Literal{literal_type: {:boolean, true}}
  defp encode_literal(false), do: %Expression.Literal{literal_type: {:boolean, false}}

  defp encode_literal({:byte, value})
       when is_integer(value) and value >= -128 and value <= 127 do
    %Expression.Literal{literal_type: {:byte, value}}
  end

  defp encode_literal({:short, value})
       when is_integer(value) and value >= -32_768 and value <= 32_767 do
    %Expression.Literal{literal_type: {:short, value}}
  end

  defp encode_literal({:float, value}) when is_number(value) do
    %Expression.Literal{literal_type: {:float, value * 1.0}}
  end

  defp encode_literal(v) when is_integer(v) and v >= -2_147_483_648 and v <= 2_147_483_647 do
    %Expression.Literal{literal_type: {:integer, v}}
  end

  defp encode_literal(v)
       when is_integer(v) and v >= -9_223_372_036_854_775_808 and v <= 9_223_372_036_854_775_807 do
    %Expression.Literal{literal_type: {:long, v}}
  end

  defp encode_literal(v) when is_integer(v) do
    encode_literal({:decimal, Integer.to_string(v)})
  end

  defp encode_literal(v) when is_float(v) do
    %Expression.Literal{literal_type: {:double, v}}
  end

  # Use :normal (plain) formatting, never the default :scientific. Scientific
  # notation (e.g. "1.5E+10") both breaks the server's string parse and confuses
  # infer_decimal_precision_scale/1, which would count "5E+10" as fractional digits
  # and yield a bogus precision/scale that overflows the value (FABLE-33).
  defp encode_literal(%Decimal{} = d) do
    encode_literal({:decimal, Decimal.to_string(d, :normal)})
  end

  defp encode_literal({:decimal, value}) when is_binary(value) do
    {precision, scale} = infer_decimal_precision_scale(value)

    %Expression.Literal{
      literal_type:
        {:decimal, %Expression.Literal.Decimal{value: value, precision: precision, scale: scale}}
    }
  end

  defp encode_literal({:decimal, value, precision, scale})
       when is_binary(value) and is_integer(precision) and is_integer(scale) do
    %Expression.Literal{
      literal_type:
        {:decimal, %Expression.Literal.Decimal{value: value, precision: precision, scale: scale}}
    }
  end

  defp encode_literal({:binary, value}) when is_binary(value) do
    %Expression.Literal{literal_type: {:binary, value}}
  end

  defp encode_literal({:calendar_interval, months, days, microseconds})
       when is_integer(months) and is_integer(days) and is_integer(microseconds) do
    %Expression.Literal{
      literal_type:
        {:calendar_interval,
         %Expression.Literal.CalendarInterval{
           months: months,
           days: days,
           microseconds: microseconds
         }}
    }
  end

  defp encode_literal({:year_month_interval, months}) when is_integer(months) do
    %Expression.Literal{literal_type: {:year_month_interval, months}}
  end

  defp encode_literal({:day_time_interval, microseconds}) when is_integer(microseconds) do
    %Expression.Literal{literal_type: {:day_time_interval, microseconds}}
  end

  defp encode_literal(v) when is_list(v) do
    encode_literal({:array, v})
  end

  defp encode_literal(v) when is_map(v) and not is_struct(v) do
    encode_literal({:map, v})
  end

  defp encode_literal({:array, elements}) when is_list(elements) do
    element_type = infer_collection_element_type(elements)

    %Expression.Literal{
      literal_type:
        {:array,
         %Expression.Literal.Array{
           element_type: element_type,
           elements:
             Enum.map(elements, fn el ->
               el |> encode_literal() |> promote_literal_to_type(element_type)
             end)
         }}
    }
  end

  defp encode_literal({:map, map}) when is_map(map) do
    key_type = infer_collection_element_type(Map.keys(map))
    value_type = infer_collection_element_type(Map.values(map))

    {keys, values} =
      map
      |> Enum.map(fn {k, v} ->
        {
          k |> encode_literal() |> promote_literal_to_type(key_type),
          v |> encode_literal() |> promote_literal_to_type(value_type)
        }
      end)
      |> Enum.unzip()

    %Expression.Literal{
      literal_type:
        {:map,
         %Expression.Literal.Map{
           key_type: key_type,
           value_type: value_type,
           keys: keys,
           values: values
         }}
    }
  end

  defp encode_literal({:struct, elements}) when is_list(elements) do
    {fields, encoded_elements} =
      elements
      |> Enum.with_index(1)
      |> Enum.map(fn {entry, idx} ->
        case entry do
          {name, value} when is_binary(name) ->
            {%DataType.StructField{
               name: name,
               data_type: infer_literal_data_type(value),
               nullable: true
             }, encode_literal(value)}

          {name, value} when is_atom(name) and not is_nil(name) and not is_boolean(name) ->
            {%DataType.StructField{
               name: Atom.to_string(name),
               data_type: infer_literal_data_type(value),
               nullable: true
             }, encode_literal(value)}

          value ->
            {%DataType.StructField{
               name: "col#{idx}",
               data_type: infer_literal_data_type(value),
               nullable: true
             }, encode_literal(value)}
        end
      end)
      |> Enum.unzip()

    struct_type = %DataType{kind: {:struct, %DataType.Struct{fields: fields}}}

    %Expression.Literal{
      literal_type:
        {:struct,
         %Expression.Literal.Struct{
           struct_type: struct_type,
           elements: encoded_elements
         }}
    }
  end

  defp encode_literal(v) when is_binary(v) do
    if String.valid?(v) do
      %Expression.Literal{literal_type: {:string, v}}
    else
      raise ArgumentError,
            "binary literal contains invalid UTF-8; wrap as {:binary, value} to send raw bytes"
    end
  end

  defp encode_literal(%Date{} = date) do
    %Expression.Literal{literal_type: {:date, Date.diff(date, ~D[1970-01-01])}}
  end

  defp encode_literal(%DateTime{} = datetime) do
    %Expression.Literal{literal_type: {:timestamp, DateTime.to_unix(datetime, :microsecond)}}
  end

  defp encode_literal(%NaiveDateTime{} = datetime) do
    %Expression.Literal{
      literal_type:
        {:timestamp_ntz, NaiveDateTime.diff(datetime, ~N[1970-01-01 00:00:00], :microsecond)}
    }
  end

  defp encode_literal(%Time{microsecond: {_usec, precision}} = time) do
    %Expression.Literal{
      literal_type:
        {:time, %Expression.Literal.Time{nano: time_to_nanos(time), precision: precision}}
    }
  end

  # Nanosecond-precision values (Spark 4.3): TIME(7..9) rides the existing Time
  # literal; timestamps use the dedicated nanos arms, which carry epoch micros
  # plus the nanoseconds within that microsecond.
  defp encode_literal(%SparkEx.Nanos{value: %Time{}} = nanos) do
    %Expression.Literal{
      literal_type:
        {:time,
         %Expression.Literal.Time{
           nano: SparkEx.Nanos.to_integer(nanos),
           precision: nanos.precision
         }}
    }
  end

  defp encode_literal(%SparkEx.Nanos{value: %NaiveDateTime{}} = nanos) do
    %Expression.Literal{
      literal_type:
        {:timestamp_ntz_nanos,
         %Expression.Literal.TimestampNTZNanos{
           epoch_micros: SparkEx.Nanos.epoch_micros(nanos),
           nanos_within_micro: nanos.nanosecond,
           precision: nanos.precision
         }}
    }
  end

  defp encode_literal(%SparkEx.Nanos{value: %DateTime{}} = nanos) do
    %Expression.Literal{
      literal_type:
        {:timestamp_ltz_nanos,
         %Expression.Literal.TimestampLTZNanos{
           epoch_micros: SparkEx.Nanos.epoch_micros(nanos),
           nanos_within_micro: nanos.nanosecond,
           precision: nanos.precision
         }}
    }
  end

  # Explorer/Elixir non-finite float sentinels. These must precede the generic
  # atom clause below, which would otherwise encode them as strings and silently
  # change the column type on a collect -> create_dataframe round-trip.
  # Protobuf encodes :nan / :infinity / :negative_infinity for double fields.
  defp encode_literal(:nan), do: %Expression.Literal{literal_type: {:double, :nan}}

  defp encode_literal(:infinity), do: %Expression.Literal{literal_type: {:double, :infinity}}

  defp encode_literal(:neg_infinity),
    do: %Expression.Literal{literal_type: {:double, :negative_infinity}}

  # Atoms (nil/true/false are handled above) encode as strings, matching
  # create_dataframe's inference for atom values.
  defp encode_literal(v) when is_atom(v) do
    encode_literal(Atom.to_string(v))
  end

  defp encode_literal(other) do
    raise ArgumentError,
          "cannot encode #{inspect(other)} as a Spark literal; supported values: " <>
            "nil, booleans, numbers, strings, atoms, Decimal, Date, Time, DateTime, " <>
            "NaiveDateTime, lists, maps, and tagged tuples such as {:binary, bytes}, " <>
            "{:decimal, string}, {:array, list}, {:map, map}, {:struct, fields}"
  end

  defp encode_map_literal_expression(map) when map_size(map) == 0 do
    encode_expression({:fn, "map", [], false})
  end

  defp encode_map_literal_expression(map) do
    values = Map.values(map)

    cond do
      mixed_list_value_types?(values) ->
        map_args =
          map
          |> Enum.flat_map(fn {k, v} ->
            [{:lit, to_string(k)}, {:lit, normalize_mixed_list_map_value(v)}]
          end)

        encode_expression({:fn, "map", map_args, false})

      mixed_complex_scalar_map_values?(values) ->
        map_args =
          map
          |> Enum.flat_map(fn {k, v} ->
            [{:lit, to_string(k)}, {:lit, map_value_to_string_literal(v)}]
          end)

        encode_expression({:fn, "map", map_args, false})

      true ->
        map_args =
          map
          |> Enum.flat_map(fn {k, v} -> [{:lit, k}, {:lit, v}] end)

        encode_expression({:fn, "map", map_args, false})
    end
  end

  defp mixed_list_value_types?(values) do
    Enum.all?(values, &is_list/1) and
      values
      |> Enum.map(&infer_collection_element_type/1)
      |> Enum.uniq()
      |> length() > 1
  end

  defp normalize_mixed_list_map_value(value) when is_list(value) do
    Enum.map(value, &normalize_mixed_list_element/1)
  end

  defp normalize_mixed_list_map_value(value), do: map_value_to_string_literal(value)

  defp normalize_mixed_list_element(nil), do: nil
  defp normalize_mixed_list_element(value) when is_binary(value), do: value

  defp normalize_mixed_list_element(value)
       when (is_map(value) and not is_struct(value)) or is_list(value) or is_tuple(value) do
    value
    |> normalize_json_literal_value()
    |> Jason.encode!()
  end

  defp normalize_mixed_list_element(value), do: to_string(value)

  defp mixed_complex_scalar_map_values?(values) do
    has_complex = Enum.any?(values, &complex_literal_value?/1)
    has_scalar = Enum.any?(values, &(not complex_literal_value?(&1)))
    has_complex and has_scalar
  end

  defp complex_literal_value?(value) do
    (is_map(value) and not is_struct(value)) or is_list(value) or is_tuple(value)
  end

  defp map_value_to_string_literal(nil), do: nil
  defp map_value_to_string_literal(value) when is_binary(value), do: value

  defp map_value_to_string_literal(value)
       when (is_map(value) and not is_struct(value)) or is_list(value) or is_tuple(value) do
    value
    |> normalize_json_literal_value()
    |> Jason.encode!()
  end

  defp map_value_to_string_literal(value), do: to_string(value)

  defp normalize_json_literal_value(value) when is_list(value) do
    Enum.map(value, &normalize_json_literal_value/1)
  end

  defp normalize_json_literal_value(value) when is_tuple(value) do
    value
    |> Tuple.to_list()
    |> Enum.map(&normalize_json_literal_value/1)
  end

  defp normalize_json_literal_value(value) when is_map(value) do
    value
    |> Map.new(fn {k, v} -> {to_string(k), normalize_json_literal_value(v)} end)
  end

  defp normalize_json_literal_value(value), do: value

  defp maybe_encode_update_value(nil), do: nil
  defp maybe_encode_update_value(expr), do: encode_expression(expr)

  defp encode_sort_order({:sort_order, expr, direction, null_ordering}) do
    %Expression.SortOrder{
      child: encode_expression(expr),
      direction: encode_sort_direction(direction),
      null_ordering: encode_null_ordering(null_ordering, direction)
    }
  end

  defp encode_sort_order({:col, _name} = col_expr) do
    %Expression.SortOrder{
      child: encode_expression(col_expr),
      direction: :SORT_DIRECTION_ASCENDING,
      null_ordering: :SORT_NULLS_FIRST
    }
  end

  defp encode_sort_order(other) do
    %Expression.SortOrder{
      child: encode_expression(other),
      direction: :SORT_DIRECTION_ASCENDING,
      null_ordering: :SORT_NULLS_FIRST
    }
  end

  defp encode_sort_direction(:asc), do: :SORT_DIRECTION_ASCENDING
  defp encode_sort_direction(:desc), do: :SORT_DIRECTION_DESCENDING

  defp encode_null_ordering(nil, :desc), do: :SORT_NULLS_LAST
  defp encode_null_ordering(nil, _direction), do: :SORT_NULLS_FIRST
  defp encode_null_ordering(:nulls_first, _direction), do: :SORT_NULLS_FIRST
  defp encode_null_ordering(:nulls_last, _direction), do: :SORT_NULLS_LAST

  defp time_to_nanos(%Time{microsecond: {usec, _precision}} = time) do
    {seconds, _usecs} = Time.to_seconds_after_midnight(time)
    seconds * 1_000_000_000 + usec * 1000
  end

  defp encode_join_type(:inner), do: :JOIN_TYPE_INNER
  defp encode_join_type(:full), do: :JOIN_TYPE_FULL_OUTER
  defp encode_join_type(:left), do: :JOIN_TYPE_LEFT_OUTER
  defp encode_join_type(:right), do: :JOIN_TYPE_RIGHT_OUTER
  defp encode_join_type(:left_anti), do: :JOIN_TYPE_LEFT_ANTI
  defp encode_join_type(:left_semi), do: :JOIN_TYPE_LEFT_SEMI
  defp encode_join_type(:cross), do: :JOIN_TYPE_CROSS
  defp encode_join_type(other), do: raise(ArgumentError, "invalid join type: #{inspect(other)}")

  defp encode_group_type(:groupby), do: :GROUP_TYPE_GROUPBY
  defp encode_group_type(:rollup), do: :GROUP_TYPE_ROLLUP
  defp encode_group_type(:cube), do: :GROUP_TYPE_CUBE
  defp encode_group_type(:pivot), do: :GROUP_TYPE_PIVOT

  defp encode_set_op_type(:union), do: :SET_OP_TYPE_UNION
  defp encode_set_op_type(:intersect), do: :SET_OP_TYPE_INTERSECT
  defp encode_set_op_type(:except), do: :SET_OP_TYPE_EXCEPT
  defp encode_set_op_type(:minus), do: :SET_OP_TYPE_EXCEPT

  # --- Window frame encoding ---

  defp encode_window_frame(nil), do: nil

  defp encode_window_frame({frame_type, lower, upper}) do
    %Expression.Window.WindowFrame{
      frame_type: encode_frame_type(frame_type),
      lower: encode_frame_boundary(lower, frame_type),
      upper: encode_frame_boundary(upper, frame_type)
    }
  end

  defp encode_frame_type(:rows), do: :FRAME_TYPE_ROW
  defp encode_frame_type(:range), do: :FRAME_TYPE_RANGE

  @jvm_long_min -9_223_372_036_854_775_808
  @jvm_long_max 9_223_372_036_854_775_807
  @jvm_int_min -2_147_483_648
  @jvm_int_max 2_147_483_647

  defp encode_frame_boundary(:current_row, _frame_type) do
    %Expression.Window.WindowFrame.FrameBoundary{boundary: {:current_row, true}}
  end

  # PySpark maps a boundary of 0 to current_row = True for BOTH ROW and RANGE
  # frames (connect/expressions.py:1151-1153, 1190-1192). Encoding 0 as a value
  # literal breaks RANGE frames: a long-literal boundary forces Catalyst to
  # require a single numeric order column, so `range_between(0, :unbounded_following)`
  # over a timestamp or multi-column ordering fails analysis on the server while
  # the identical PySpark call works (FABLE-07).
  defp encode_frame_boundary(0, _frame_type) do
    %Expression.Window.WindowFrame.FrameBoundary{boundary: {:current_row, true}}
  end

  defp encode_frame_boundary(boundary, _frame_type)
       when boundary in [:unbounded, :unbounded_preceding, :unbounded_following] do
    %Expression.Window.WindowFrame.FrameBoundary{boundary: {:unbounded, true}}
  end

  defp encode_frame_boundary(n, _frame_type)
       when n in [@jvm_long_min, @jvm_long_max] do
    %Expression.Window.WindowFrame.FrameBoundary{boundary: {:unbounded, true}}
  end

  # ROW frames use a 32-bit integer literal. PySpark raises if the offset
  # falls outside JVM_INT range; mirror that to fail fast instead of
  # silently truncating on the wire.
  defp encode_frame_boundary(n, :rows)
       when is_integer(n) and n >= @jvm_int_min and n <= @jvm_int_max do
    %Expression.Window.WindowFrame.FrameBoundary{
      boundary:
        {:value,
         %Expression{expr_type: {:literal, %Expression.Literal{literal_type: {:integer, n}}}}}
    }
  end

  defp encode_frame_boundary(n, :rows) when is_integer(n) do
    raise ArgumentError,
          "row-frame offset #{n} is outside JVM int range " <>
            "(#{@jvm_int_min}..#{@jvm_int_max}); use range_between/3 or :unbounded_preceding/:unbounded_following"
  end

  defp encode_frame_boundary(n, :range) when is_integer(n) do
    %Expression.Window.WindowFrame.FrameBoundary{
      boundary:
        {:value,
         %Expression{expr_type: {:literal, %Expression.Literal{literal_type: {:long, n}}}}}
    }
  end

  defp infer_collection_element_type([]), do: null_data_type()

  defp infer_collection_element_type(values) do
    values
    |> Enum.map(&infer_literal_data_type/1)
    |> Enum.reduce(&merge_literal_data_types/2)
  end

  defp infer_literal_data_type(nil), do: null_data_type()
  defp infer_literal_data_type(true), do: %DataType{kind: {:boolean, %DataType.Boolean{}}}
  defp infer_literal_data_type(false), do: %DataType{kind: {:boolean, %DataType.Boolean{}}}
  defp infer_literal_data_type({:byte, _v}), do: %DataType{kind: {:byte, %DataType.Byte{}}}
  defp infer_literal_data_type({:short, _v}), do: %DataType{kind: {:short, %DataType.Short{}}}
  defp infer_literal_data_type({:float, _v}), do: %DataType{kind: {:float, %DataType.Float{}}}

  defp infer_literal_data_type(v)
       when is_integer(v) and v >= -2_147_483_648 and v <= 2_147_483_647 do
    %DataType{kind: {:integer, %DataType.Integer{}}}
  end

  defp infer_literal_data_type(v)
       when is_integer(v) and v >= -9_223_372_036_854_775_808 and
              v <= 9_223_372_036_854_775_807,
       do: %DataType{kind: {:long, %DataType.Long{}}}

  # Integers outside int64 encode as decimal literals; the collection element
  # type must agree or the server rejects the proto (element_type Long with a
  # decimal child).
  defp infer_literal_data_type(v) when is_integer(v),
    do: infer_literal_data_type({:decimal, Integer.to_string(v)})

  defp infer_literal_data_type(v) when v in [:nan, :infinity, :neg_infinity],
    do: %DataType{kind: {:double, %DataType.Double{}}}

  defp infer_literal_data_type(v) when is_float(v),
    do: %DataType{kind: {:double, %DataType.Double{}}}

  defp infer_literal_data_type(%Decimal{} = d) do
    infer_literal_data_type({:decimal, Decimal.to_string(d, :normal)})
  end

  defp infer_literal_data_type({:decimal, value}) when is_binary(value) do
    {precision, scale} = infer_decimal_precision_scale(value)
    %DataType{kind: {:decimal, %DataType.Decimal{precision: precision, scale: scale}}}
  end

  defp infer_literal_data_type({:decimal, _value, precision, scale})
       when is_integer(precision) and is_integer(scale) do
    %DataType{kind: {:decimal, %DataType.Decimal{precision: precision, scale: scale}}}
  end

  defp infer_literal_data_type({:binary, _value}),
    do: %DataType{kind: {:binary, %DataType.Binary{}}}

  defp infer_literal_data_type({:calendar_interval, _months, _days, _micros}) do
    %DataType{kind: {:calendar_interval, %DataType.CalendarInterval{}}}
  end

  defp infer_literal_data_type({:year_month_interval, _months}) do
    %DataType{kind: {:year_month_interval, %DataType.YearMonthInterval{}}}
  end

  defp infer_literal_data_type({:day_time_interval, _micros}) do
    %DataType{kind: {:day_time_interval, %DataType.DayTimeInterval{}}}
  end

  defp infer_literal_data_type(v) when is_list(v) do
    infer_literal_data_type({:array, v})
  end

  defp infer_literal_data_type(v) when is_map(v) and not is_struct(v) do
    infer_literal_data_type({:map, v})
  end

  defp infer_literal_data_type({:array, elements}) when is_list(elements) do
    %DataType{
      kind:
        {:array,
         %DataType.Array{
           element_type: infer_collection_element_type(elements),
           contains_null: true
         }}
    }
  end

  defp infer_literal_data_type({:map, map}) when is_map(map) do
    %DataType{
      kind:
        {:map,
         %DataType.Map{
           key_type: infer_collection_element_type(Map.keys(map)),
           value_type: infer_collection_element_type(Map.values(map)),
           value_contains_null: true
         }}
    }
  end

  defp infer_literal_data_type({:struct, elements}) when is_list(elements) do
    fields =
      elements
      |> Enum.with_index(1)
      |> Enum.map(fn {entry, idx} ->
        case entry do
          {name, value} when is_binary(name) ->
            %DataType.StructField{
              name: name,
              data_type: infer_literal_data_type(value),
              nullable: true
            }

          {name, value} when is_atom(name) and not is_nil(name) and not is_boolean(name) ->
            %DataType.StructField{
              name: Atom.to_string(name),
              data_type: infer_literal_data_type(value),
              nullable: true
            }

          value ->
            %DataType.StructField{
              name: "col#{idx}",
              data_type: infer_literal_data_type(value),
              nullable: true
            }
        end
      end)

    %DataType{kind: {:struct, %DataType.Struct{fields: fields}}}
  end

  defp infer_literal_data_type(v) when is_binary(v) do
    if String.valid?(v) do
      %DataType{kind: {:string, %DataType.String{}}}
    else
      %DataType{kind: {:binary, %DataType.Binary{}}}
    end
  end

  defp infer_literal_data_type(%Date{}), do: %DataType{kind: {:date, %DataType.Date{}}}

  defp infer_literal_data_type(%DateTime{}),
    do: %DataType{kind: {:timestamp, %DataType.Timestamp{}}}

  defp infer_literal_data_type(%NaiveDateTime{}),
    do: %DataType{kind: {:timestamp_ntz, %DataType.TimestampNTZ{}}}

  defp infer_literal_data_type(%Time{}), do: %DataType{kind: {:time, %DataType.Time{}}}

  defp infer_literal_data_type(%SparkEx.Nanos{value: %Time{}, precision: p}),
    do: %DataType{kind: {:time, %DataType.Time{precision: p}}}

  defp infer_literal_data_type(%SparkEx.Nanos{value: %NaiveDateTime{}, precision: p}),
    do: %DataType{kind: {:timestamp_ntz_nanos, %DataType.TimestampNTZNanos{precision: p}}}

  defp infer_literal_data_type(%SparkEx.Nanos{value: %DateTime{}, precision: p}),
    do: %DataType{kind: {:timestamp_ltz_nanos, %DataType.TimestampLTZNanos{precision: p}}}

  defp infer_literal_data_type(_), do: %DataType{kind: {:string, %DataType.String{}}}

  # Promotes a child literal so its `literal_type` matches the merged
  # element_type of its container. Without this, a `[1, 2_147_483_648]` array
  # ends up with `element_type: long` while the first child stays `:integer`,
  # which Spark refuses to deserialize.
  defp promote_literal_to_type(
         %Expression.Literal{literal_type: {:null, _}} = lit,
         %DataType{} = type
       ) do
    %Expression.Literal{lit | literal_type: {:null, type}}
  end

  defp promote_literal_to_type(
         %Expression.Literal{literal_type: {:integer, v}} = lit,
         %DataType{kind: {:long, _}}
       ),
       do: %Expression.Literal{lit | literal_type: {:long, v}}

  defp promote_literal_to_type(
         %Expression.Literal{literal_type: {:integer, v}} = lit,
         %DataType{kind: {:double, _}}
       ),
       do: %Expression.Literal{lit | literal_type: {:double, v * 1.0}}

  defp promote_literal_to_type(
         %Expression.Literal{literal_type: {:long, v}} = lit,
         %DataType{kind: {:double, _}}
       ),
       do: %Expression.Literal{lit | literal_type: {:double, v * 1.0}}

  defp promote_literal_to_type(
         %Expression.Literal{literal_type: {tag, v}} = lit,
         %DataType{kind: {:decimal, %DataType.Decimal{precision: p, scale: sc}}}
       )
       when tag in [:integer, :long, :byte, :short] do
    %Expression.Literal{
      lit
      | literal_type:
          {:decimal,
           %Expression.Literal.Decimal{
             value: Integer.to_string(v),
             precision: p,
             scale: sc
           }}
    }
  end

  defp promote_literal_to_type(
         %Expression.Literal{literal_type: {:decimal, %Expression.Literal.Decimal{} = d}} = lit,
         %DataType{kind: {:decimal, %DataType.Decimal{precision: p, scale: sc}}}
       ) do
    %Expression.Literal{lit | literal_type: {:decimal, %{d | precision: p, scale: sc}}}
  end

  defp promote_literal_to_type(%Expression.Literal{} = lit, _), do: lit

  defp merge_literal_data_types(%DataType{kind: {:null, _}}, right), do: right
  defp merge_literal_data_types(left, %DataType{kind: {:null, _}}), do: left

  defp merge_literal_data_types(
         %DataType{kind: {:integer, _}},
         %DataType{kind: {:long, _}}
       ),
       do: %DataType{kind: {:long, %DataType.Long{}}}

  defp merge_literal_data_types(
         %DataType{kind: {:long, _}},
         %DataType{kind: {:integer, _}}
       ),
       do: %DataType{kind: {:long, %DataType.Long{}}}

  defp merge_literal_data_types(%DataType{kind: {:double, _}} = left, %DataType{kind: {tag, _}})
       when tag in [:integer, :long, :double],
       do: left

  defp merge_literal_data_types(%DataType{kind: {tag, _}}, %DataType{kind: {:double, _}} = right)
       when tag in [:integer, :long, :double],
       do: right

  defp merge_literal_data_types(
         %DataType{kind: {:decimal, %DataType.Decimal{} = left}},
         %DataType{kind: {:decimal, %DataType.Decimal{} = right}}
       ) do
    scale = max(left.scale || 0, right.scale || 0)

    precision =
      max((left.precision || 0) - (left.scale || 0), (right.precision || 0) - (right.scale || 0)) +
        scale

    %DataType{kind: {:decimal, %DataType.Decimal{precision: precision, scale: scale}}}
  end

  defp merge_literal_data_types(%DataType{kind: {:decimal, _}} = left, %DataType{kind: {tag, _}})
       when tag in [:byte, :short, :integer, :long],
       do: merge_literal_data_types(left, integral_decimal_type(tag))

  defp merge_literal_data_types(%DataType{kind: {tag, _}}, %DataType{kind: {:decimal, _}} = right)
       when tag in [:byte, :short, :integer, :long],
       do: merge_literal_data_types(integral_decimal_type(tag), right)

  defp merge_literal_data_types(left, right) do
    if left == right do
      left
    else
      raise ArgumentError,
            "heterogeneous element types in literal collection: #{inspect(left)} vs #{inspect(right)}. " <>
              "Wrap mixed values in explicit casts or split into separate columns."
    end
  end

  defp null_data_type, do: %DataType{kind: {:null, %DataType.NULL{}}}

  # Widest decimal representation of each integral type (Spark's own mapping).
  defp integral_decimal_type(:byte), do: decimal_type(3)
  defp integral_decimal_type(:short), do: decimal_type(5)
  defp integral_decimal_type(:integer), do: decimal_type(10)
  defp integral_decimal_type(:long), do: decimal_type(20)

  defp decimal_type(precision),
    do: %DataType{kind: {:decimal, %DataType.Decimal{precision: precision, scale: 0}}}

  # Infers precision and scale from a decimal string value.
  # Matches PySpark's behavior of computing from the actual value.
  defp infer_decimal_precision_scale(value) when is_binary(value) do
    stripped = String.trim_leading(value, "-")

    case String.split(stripped, ".") do
      [int_part] ->
        precision = max(String.length(int_part), 1)
        {precision, 0}

      [int_part, frac_part] ->
        scale = String.length(frac_part)
        int_digits = String.length(String.trim_leading(int_part, "0"))
        precision = max(int_digits + scale, 1)
        {precision, scale}
    end
  end

  defp named_lambda_variable(name) when is_binary(name) and byte_size(name) > 0 do
    %Expression.UnresolvedNamedLambdaVariable{name_parts: [name]}
  end

  defp named_lambda_variable(name) do
    raise ArgumentError, "lambda variable name must be a nonempty string, got: #{inspect(name)}"
  end
end
