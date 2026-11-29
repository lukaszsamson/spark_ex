# Declarative Pipelines

`SparkEx.Pipeline` is a programmatic client for Spark Declarative Pipelines
(SDP). You describe a dataflow graph (the datasets you want and the queries
that produce them) and the server works out the order, runs the flows and
reports progress.

Requires Spark 4.1 or newer. Auto CDC flows need Spark 4.2; SCD type 2 and the
`track_history_*` options need Spark 4.3.

## A complete pipeline

```elixir
import SparkEx.Functions, only: [col: 1, expr: 1]
alias SparkEx.{DataFrame, Pipeline, Reader, StreamReader}

{:ok, pipeline} =
  Pipeline.create(session,
    default_database: "demo",
    storage: "file:///tmp/demo_pipeline"
  )

# Materialized views: recomputed from a batch query on each run.
:ok = Pipeline.materialized_view(pipeline, "numbers", SparkEx.range(session, 100))

evens = session |> Reader.table("numbers") |> DataFrame.filter(expr("id % 2 = 0"))
:ok = Pipeline.materialized_view(pipeline, "evens", evens, comment: "even ids")

# The same graph can mix in SQL definitions.
:ok = Pipeline.sql(pipeline, "CREATE MATERIALIZED VIEW total AS SELECT count(*) AS n FROM evens")

# A streaming table, fed incrementally from a streaming read.
ids = session |> StreamReader.new() |> StreamReader.table("numbers") |> DataFrame.select([col("id")])
:ok = Pipeline.streaming_table(pipeline, "ids", query: ids)

{:ok, events} = Pipeline.run(pipeline, on_event: &IO.puts(&1.message))
:ok = Pipeline.drop(pipeline)
```

Queries are ordinary `SparkEx.DataFrame`s. They refer to other datasets of the
pipeline by name, and the server resolves those names against the graph when
the run starts, so the order of the definitions does not matter. Do not call
`collect/1`, `schema/1` or another action on a DataFrame that reads a pipeline
dataset before the run: the dataset does not exist yet.

## Defining the graph

Every function sends one command (two for a dataset defined together with its
query) and returns `:ok` or `{:error, reason}`.

| Function | Defines |
|---|---|
| `Pipeline.streaming_table/3` | A streaming table. With `query:` it also defines the flow that fills it; without, feed it with `append_flow/4` or `auto_cdc_flow/4`. |
| `Pipeline.materialized_view/4` | A materialized view and its batch query. |
| `Pipeline.temporary_view/4` | A view that only other elements of the pipeline can read. |
| `Pipeline.sink/4` | A streaming write target outside the catalog (a format plus options). |
| `Pipeline.append_flow/4` | An extra flow appending a DataFrame to a streaming table or a sink. |
| `Pipeline.auto_cdc_flow/4` | A change-data-capture flow into a streaming table. |
| `Pipeline.sql/3`, `Pipeline.sql_file/2` | Whatever the SQL text defines (`CREATE MATERIALIZED VIEW`, `CREATE STREAMING TABLE`, `CREATE FLOW`, ...). |

Tables and materialized views accept `:comment`, `:table_properties`,
`:partition_cols`, `:cluster_by`, `:schema` (a DDL string, a `SparkEx.Types`
struct type or a `DataType`) and `:format`. Flows accept `:spark_conf`.

`Pipeline.create/2` sets the session's current catalog and database to the
graph defaults. This is server behavior and also happens with PySpark.

## Running

```elixir
{:ok, events} = Pipeline.run(pipeline)                 # update every dataset
{:ok, events} = Pipeline.run(pipeline, dry: true)      # validate only
{:ok, events} = Pipeline.run(pipeline, refresh: ["total"], full_refresh: ["ids"])
{:ok, events} = Pipeline.run(pipeline, full_refresh_all: true)
```

`run/2` blocks until the run ends and returns the `SparkEx.Pipeline.Event`s
(a timestamp and a display message such as `"Flow spark_catalog.demo.total has
COMPLETED."`). Pass `on_event:` to see them as they arrive. A failed run returns
`{:error, %SparkEx.Error.Remote{}}`.

`stream_run/2` returns the events as a lazy stream of `{:ok, event}` items,
ended by `{:error, reason}` if the run fails:

```elixir
{:ok, stream} = Pipeline.stream_run(pipeline)

Enum.each(stream, fn
  {:ok, event} -> IO.puts(event.message)
  {:error, error} -> IO.puts("run failed: " <> Exception.message(error))
end)
```

Things to know about runs:

- **Storage is required.** The server needs a location for streaming
  checkpoints and run metadata. Pass `storage:` to `create/2` (the default for
  the graph) or to the run. Use a URI the server can write to, such as
  `file:///...` or an object-store path. Reuse the same location across runs of
  the same pipeline so streaming tables continue from their checkpoints.
- **A graph can be started once.** A second `run/2` or `stream_run/2` on the same
  graph, including after a dry run, fails with "Pipeline execution for graph ID
  ... already exists". Create a new graph (and define its elements again) for
  each run; a small function that takes the pipeline and defines everything
  makes this a one-liner. The catalog tables and the storage location carry the
  state between runs, not the graph.
- A dry run resolves and validates the whole graph, including Auto CDC
  arguments, without writing anything.

## Auto CDC

```elixir
:ok = Pipeline.streaming_table(pipeline, "customers")

:ok =
  Pipeline.auto_cdc_flow(pipeline, "customers", "customers_changes",
    keys: ["id"],
    sequence_by: "updated_at",
    apply_as_deletes: "op = 'DELETE'",
    except_column_list: ["op"],
    stored_as_scd_type: 2,
    track_history_column_list: ["name", "tier"]
  )
```

The target is a streaming table without a query; the source names a dataset
that is read as a stream of change events. `keys`, `column_list`,
`except_column_list` and the `track_history_*` lists take unqualified column
names or `SparkEx.Column`s; `sequence_by` and `apply_as_deletes` take SQL text
or a column.

`stored_as_scd_type: 1` (the server default) keeps the latest row per key.
Type 2 keeps history; `track_history_column_list` or
`track_history_except_column_list` chooses which column changes open a new
history record. The include and except forms are mutually exclusive, and the
history options are rejected unless the type is 2. Key columns cannot be
tracked.

Auto CDC applies changes with `MERGE`, for both SCD types, so the target table
must live in a catalog whose tables support row-level operations (for example
Iceberg or Delta). Against the built-in session catalog a real run fails with
`AUTOCDC_TARGET_DOES_NOT_SUPPORT_MERGE`; a dry run still validates the flow.

## Not covered

- **The `spark-pipelines` command line tool, `spark-pipeline.yml` project
  specs and project scaffolding.** These are packaging around the protocol,
  not part of it. Build the graph from your own code or configuration instead.
- **The query-function execution signal stream** (and
  `DefineFlowQueryFunctionResult`). It exists so a server can ask a Python
  client to re-run a flow function it could not analyze eagerly. SparkEx sends
  every flow as an unresolved plan, which never needs re-evaluation, and the
  Spark 4.3 server rejects these commands as unsupported.
- **`ExecuteOutputFlows`** and **one-time (`once`) flows**: rejected by the
  Spark 4.3 server.
- **`apply_as_truncates` and the `ignore_null_updates_*` Auto CDC options**:
  present in the protocol but ignored by the Spark 4.3 server, and not sent by
  PySpark either.
- **Source code locations** on definitions. They only decorate server-side
  error messages.

## Verification status

Checked against live servers: graph creation and drop, all four output kinds,
relation flows, append flows into tables and sinks, SQL definitions, dry runs,
real runs, refresh selections and failure reporting on Spark 4.1.1, 4.2.0 and
4.3.0; Auto CDC definitions and their dry-run validation on 4.2.0 (SCD type 1)
and 4.3.0 (SCD types 1 and 2).

Not checked end to end: a real Auto CDC run that writes rows, for either SCD
type, because it needs a catalog with row-level operations and none was
available for these Spark versions. The encoded commands are covered by unit
tests and accepted by the server's dry-run validation.
