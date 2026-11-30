# Spark 4.3 APIs and compatibility

SparkEx retains Spark 3.5–4.3 support. The vendored protocol is Spark 4.3.0; it
only adds to 4.2 (one relation, two data types with their literals, and three
Declarative Pipelines fields), so existing code keeps working against older
servers. New functions, relations and types require a server that implements
them. SparkEx preserves the server's errors; it does not probe the version
before each call.

## DataFrames

`DataFrame.zip/2` combines the columns of two DataFrames side by side. Both
inputs must be projections of the same underlying plan, for example two
`select/2` calls over one source. Equal row counts are not enough: Spark rejects
unrelated plans at analysis time. It is a separate operation from
`zip_with_index/2`.

## Functions

New in `SparkEx.Functions`:

| Area | Functions |
|---|---|
| Strings and encoding | `to_base32/1`, `from_base32/1`, `jaro_winkler_similarity/2` |
| Hashing | `hmac/2,3` |
| Aggregates and windows | `collect_union/1`, `counter_diff/1,2` |
| Temporal | `unix_nanos/1`, `timestamp_nanos/1` |
| VARIANT | `variant_set/3,4`, `variant_insert/3`, `variant_array_append/3`, their `try_` forms, `variant_delete/2`, `variant_strip_nulls/1,2` |

Argument conventions follow PySpark:

- VARIANT paths are string **literals** (`"$.a"`) unless a `Column` is given.
  The inserted value is a column expression: wrap literals with `lit/1`.
- `variant_delete/2` takes one path or a non-empty list of paths.
- `variant_set/4` and `variant_strip_nulls/2` take keyword options
  (`create_if_missing:` and `include_arrays:`, both defaulting to `true`).
- The optional `hmac/3` algorithm and `counter_diff/2` start time are column
  expressions, so a string names a column: use `lit("SHA-1")` for a constant.

Two existing functions gained optional arguments:

- `instr(str, substr, start, occurrence)`. When only `occurrence` is given,
  `start` defaults to 1.
- `regexp_replace(str, pattern, replacement, position)`.

SQL-only additions (`JSON_TABLE`, `LOCALTIME`, `current_timestamp(p)`, `UNNEST`,
SQL `ASOF JOIN`, `BIN BY`, `@` time travel) need no client support: use
`SparkEx.sql/2`. Some are off by default on the server (for example
`spark.sql.join.asofJoin.enabled`).

## Nanosecond temporal values

Spark 4.3 raises `TIME(p)` to precision 9 and previews `TIMESTAMP_NTZ(p)` /
`TIMESTAMP_LTZ(p)` with precision 7–9 behind
`spark.sql.timestampNanosTypes.enabled` (off by default). Elixir's `Time`,
`NaiveDateTime` and `DateTime` stop at microseconds, so SparkEx carries these
values in `SparkEx.Nanos`:

```elixir
%SparkEx.Nanos{value: ~N[2020-01-01 13:24:35.123456], nanosecond: 789, precision: 9}
```

`:value` is the microsecond-truncated value and selects the Spark type by its
struct (`Time`, `NaiveDateTime`, or a UTC `DateTime`); `:nanosecond` is the
remainder within that microsecond (0–999). `SparkEx.Nanos.to_integer/1` and
`from_integer/3` convert to and from integer nanoseconds, and `to_string/1`
renders ISO 8601 with the declared number of digits.

**Reading**

- Row results (`collect`, `to_local_iterator`, `first`, …) return
  `%SparkEx.Nanos{}` for **every** value of a column declared with precision
  7–9, including values nested in arrays, structs and maps. The type of a
  column's values therefore depends on the schema, never on the data. Columns
  with precision 0–6 keep returning plain Elixir structs.
- `DataFrame.to_explorer/2` keeps Explorer's native dtypes:
  `{:naive_datetime, :nanosecond}`, `{:datetime, :nanosecond, "Etc/UTC"}` and
  `:time` (which stores nanoseconds). Explorer truncates to microseconds only
  when you convert a series to Elixir structs; cast to `{:s, 64}` to read the
  integer nanoseconds.
- Schemas use `{:timestamp_ntz, p}` / `{:timestamp_ltz, p}` (p in 7–9) and
  `{:time, p}` in `SparkEx.Types`.

Spark Connect ships these timestamps as standard Arrow `Timestamp(NANOSECOND)`,
a signed 64-bit count, so values outside roughly 1677–2262 fail on the server
with `DATETIME_OVERFLOW` rather than arriving truncated.

**Writing**

- `Functions.lit/1` turns a `%SparkEx.Nanos{}` into a literal of the matching
  type. Plain `Time` / `NaiveDateTime` / `DateTime` literals keep their
  microsecond types.
- `create_dataframe/3` accepts `%SparkEx.Nanos{}` values in row data, at the
  top level or nested in lists and maps, and declares them with their
  precision (`TIME(9)`, `TIMESTAMP_NTZ(7)`, …). A column must not mix `Nanos`
  with other values.
- For an Explorer frame without an explicit schema, nanosecond timestamp
  columns are declared as `TIMESTAMP_NTZ(9)` / `TIMESTAMP_LTZ(9)` when the
  session has the preview flag enabled, and as the microsecond `TIMESTAMP_NTZ`
  / `TIMESTAMP` otherwise (the payload is truncated to match). The flag is read
  from the server for each such frame, so a SQL `SET` takes effect immediately.
  Pass `schema:` to choose explicitly: a microsecond type truncates, a
  `TIMESTAMP_*(p)` type keeps `p` digits.

Data with a `TIMESTAMP_NTZ(p)` / `TIMESTAMP_LTZ(p)` column of precision 7 or 8
is sent as JSON text instead of Arrow, like frames with complex columns: Spark
reads an Arrow nanosecond column as precision 9 and Explorer cannot write the
field metadata that says otherwise. This is lossless but slower for large
frames; use precision 9 to stay on the Arrow path.

Known limit: when a query result needs the JSON projection fallback (a complex
column Explorer cannot decode from Arrow), nanosecond values inside that column
arrive as ISO strings.

## Sessions and operation IDs

`SparkEx.new_session/1` (`Session.new_session/1`) starts an independent session
on the same connection settings (including `:grpc_opts`). Unlike
`clone_session/2` nothing is copied: the new session has a fresh ID and server
defaults. It issues no RPC and works on every supported server. The new session
is linked to the calling process, not to the session it was started from, so
either can be stopped without affecting the other.

Every execution now carries a client-generated operation ID:

- pass `on_operation_id: fun` to an action (including `to_local_iterator/2`) to
  receive the ID before the request is sent, e.g. to interrupt it from another
  process with `SparkEx.interrupt_operation/2`. The callback usually runs in
  the session process: keep it short. If it raises, the failure is logged and
  the action continues;
- a failed execution carries it in `SparkEx.Error.Remote`'s `:operation_id`;
- `DataFrame.last_operation_id/1` returns the ID of the session's last action,
  whether it succeeded, failed on the server or is a stream still being
  consumed. A failure that never reached the server (for example a transport
  error) does not update it. This is session-wide state, so prefer
  `:on_operation_id` when actions overlap.

A non-reattachable execution uses a fresh ID per retry: the first attempt's ID
is the one in the `[:spark_ex, :rpc, ...]` telemetry span, and each retry's
`[:spark_ex, :retry, :attempt]` event carries the ID of the attempt that failed.

## Stream deadlines

The `:timeout` of an action bounds how long the server may stay silent. For
reattachable executions SparkEx now caps each stream segment at 10 minutes
(PySpark 4.3 `RpcDeadlines`):

- a `:timeout` up to 10 minutes behaves as before: silence for that long fails
  the action with `DEADLINE_EXCEEDED`;
- with a longer or infinite `:timeout`, a segment that stays silent for 10
  minutes is treated as a dead connection. The operation keeps running on the
  server and the client resumes it with `ReattachExecute`. Each such reattach
  counts against the `:reattach` retry policy, so a connection that never
  recovers fails after `max_retries` attempts instead of hanging.

A healthy server completes every segment within
`spark.connect.execute.reattachable.senderMaxStreamDuration` (2 minutes), so the
cap does not interrupt long-running queries. Change it with
`config :spark_ex, reattach_segment_timeout_ms: ms` (`:infinity` disables it) or
per call with `reattach_segment_timeout:`. Unary RPCs keep their existing finite
timeouts, and non-reattachable executions have no cap because they cannot be
resumed.

## Reader and writer options

`option(key, nil)` removes the key on every reader and writer builder, so `nil`
never reaches the server. PySpark 4.3 ignores `None` instead and keeps an
earlier value for the key.

## Not covered

The Connect REST administration API and the gRPC UDF execution protocol have no
SparkEx API.

Declarative Pipelines, including the new SCD Type 2 Auto CDC fields, are
available through `SparkEx.Pipeline`; see
[Declarative Pipelines](pipelines.md).

## Server behavior

Changes in Spark 4.3 that can affect existing code (see the Spark SQL migration
guide for the full list):

- `DataFrame.observe` metrics count only the last successful attempt of each
  task instead of every attempt
  (`spark.sql.legacy.observeMetricsAggregateAllAttempts` restores the old sum).
- Session errors `INVALID_HANDLE.SESSION_CHANGED` / `SESSION_CLOSED` /
  `SESSION_NOT_FOUND` keep their condition names but report SQLSTATE `08003`
  instead of `HY000`. SparkEx matches on the condition name.
- `versionAsOf` / `timestampAsOf` are rejected with
  `UNSUPPORTED_FEATURE.TIME_TRAVEL` on catalog-backed V2 writes.
- Map arguments to distinct aggregates are normalized by key order.
- `ceil` and `floor` raise on overflow in ANSI mode.
- `unix_seconds`, `unix_millis` and `unix_micros` accept `TIMESTAMP_NTZ`.
