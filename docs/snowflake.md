# snowflake

This [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension exports two table functions.
Both accept `(sql, account_url, user, token, warehouse, database, schema, role)` and return typed Arrow batches.

- `snowflake_arrow` uses the Snowflake connector protocol and downloads Arrow results in parallel.
- `snowflake_jsonv2` uses the SQL API and decodes JSONv2 results. Use it for direct browser access.

If you registered the old `query` selector, switch to one of these names.
Use the same registered name for direct calls and `driver_udf`.

## Arrow connector

1. Planning asks Snowflake for the columns of the statement, without running it. Other statements are refused here.
2. Execution runs the statement and waits for its end.
3. The result arrives as Arrow: the first rows in the response, the rest in chunks of at most 16 MB on the storage of
   the cloud. A morsel generator starts the downloads, up to 10 at the same time like in the Go driver, and hands each
   over as a morsel when its response begins. Workers decode the chunks while they arrive, and the host decides how
   many workers there are, and on which instances. So decoding begins with the first chunk, and downloading does not
   wait for workers. What arrives stays in the host until a worker reads it.

It speaks the protocol of the Snowflake drivers, like the [Go driver](https://github.com/snowflakedb/gosnowflake),
because that returns Arrow.

## Arguments

| Argument | |
| --- | --- |
| `sql` | The `SELECT` statement |
| `account_url` | E.g. `https://myorg-myaccount.snowflakecomputing.com` |
| `user` | The name that the user logs in with |
| `token` | A [programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens) of the user |
| `warehouse`, `database`, `schema`, `role` | Optional, by default those of the user; also if NULL or empty |

The Arrow transport sends the token in the login body. JSONv2 sends it in the Authorization header on each
request. The PAT determines the Snowflake user for JSONv2. Both transports require the user argument.
Arguments are visible to the host and may appear in plans, logs and listings.

Both transports need the account origin in the host allowlist. Arrow downloads also need the storage origins
listed as `STAGE` by `SELECT SYSTEM$ALLOWLIST()`.

## JSONv2 in browsers

Register `snowflake_jsonv2` to use Snowflake's [SQL API](https://docs.snowflake.com/en/developer-guide/sql-api/intro).
For example, in Hyper, mount the component and use its path and your account origin in the definition below.
Empty defaults let calls omit the database, schema and role when Snowflake should choose them.

```sql
CREATE TEMPORARY FUNCTION snowflake_jsonv2(
    "sql" text, "account_url" text, "user" text, "token" text,
    "warehouse" text DEFAULT NULL, "database" text DEFAULT '',
    "schema" text DEFAULT '', "role" text DEFAULT ''
) RETURNS TABLE
AS $${
    "module_path": "/mnt/external/driver/snowflake.wasm",
    "function": "snowflake_jsonv2",
    "http_allowed_origins": ["https://myorg-myaccount.snowflakecomputing.com"]
}$$ LANGUAGE wasm STABLE;
```

Replace `<PAT>` with your own token in a trusted environment.

```sql
SELECT * FROM snowflake_jsonv2(
    'SELECT 42::NUMBER(10,0) AS ANSWER',
    'https://myorg-myaccount.snowflakecomputing.com',
    'JANE', '<PAT>', 'WH'
)
```

The driver submits a query wrapped in `SELECT * FROM (...) AS dbdcx_schema LIMIT 0` for column discovery.
Use a single SELECT or WITH query that works in a derived table. These planning requests run in Snowflake and
may incur charges. Execution submits the query separately to `/api/v2/statements`. Each submission uses the
same warehouse, database, schema and role arguments in a new session. The driver polls pending statements
on the same origin and decodes each JSONv2 result partition into typed Arrow batches.

This implementation fetches partitions sequentially and accepts up to 8 MiB per partition before and after
decompression to bound Wasm memory use. Snowflake decides the partition sizes. If a partition exceeds the
limit the query fails. Push down filters, projections or a LIMIT to reduce the result size.

## Query federation

Both functions support federation with the `snowflake` dialect.
For table discovery the host sends a table name instead of SQL. The driver quotes each identifier and describes
`SELECT * FROM <table>` in the session selected by the arguments. Pass the exact stored name, e.g. `CUSTOMERS`
for a table created without quotes. A dot in a single identifier is part of the name.

The host can combine sources when the driver function and every argument after `sql` match, including the credentials and session defaults.
For example, it can join a discovered table with a raw SELECT and send one statement for execution.
The combined statement has no source plan. The driver describes it once more to enforce the SELECT restriction
and compare its Arrow types with the host's expected types in column order. A mismatch fails before execution.

For example, a Hyper host with the function registered as `snowflake_jsonv2` can use the SQL API for a table scan.

```sql
SELECT "N_NAME"
FROM foreign_table(
    driver_udf => 'snowflake_jsonv2',
    table_name => 'NATION',
    driver_args => ROW(
        'https://myorg-myaccount.snowflakecomputing.com' AS account_url,
        'JANE' AS "user", '<PAT>' AS token, 'WH' AS warehouse,
        'SNOWFLAKE_SAMPLE_DATA' AS "database", 'TPCH_SF1' AS "schema"
    )
)
LIMIT 10
```

For `raw_sql_subquery`, replace `table_name` with `raw_sql` and supply the SELECT text. Keep the same
`driver_args` to allow a join of a discovered table and a raw query to run in Snowflake.

## Types

| Snowflake | Output |
| --- | --- |
| NUMBER | Numeric with the same precision and scale |
| FLOAT, BOOLEAN, VARCHAR, BINARY, DATE | Double, Bool, Varchar, Bytea, Date |
| TIME, TIMESTAMP_NTZ | Time, Timestamp, rounded down to microseconds |
| TIMESTAMP_LTZ, TIMESTAMP_TZ | TimestampTZ, rounded down to microseconds; the offset of TIMESTAMP_TZ is lost |
| VARIANT, OBJECT, ARRAY | JSON |

Other types are an error: cast them in the query.

## Limits

- Browser requests require CORS support from the endpoint. Check the preflight from the actual page origin.
  The SQL API and the connector login endpoint can have different CORS behavior.
- The Arrow transport uses an undocumented connector protocol. Its login names the Go driver because the
  result format depends on the client. A session token that expires during a query is not renewed.
- A canceled query keeps running in Snowflake: extensions cannot send requests while they are canceled.

## Log

Events for the log of the host, for those who run it. The host adds the call and the time.

| Topic | Level | JSON |
| --- | --- | --- |
| `query-in-progress` | trace | `code`: Snowflake still runs the query, and the request is repeated |
| `query-done` | info | `parts`, `rows`: the result |
| `part-decoded` | trace | `part`, `rows` |
| `session-not-closed` | warning | `status` or `error`: Snowflake ends the session later |
| `unexpected-response` | error | `status`, `body`: its first KiB, e.g. the page of a proxy; users get only the status |

## Build and test

`bazel build //:snowflake` builds `bazel-bin/snowflake.wasm`. `bazel test //...` runs it on the native and the browser
test host of the SDK, with rustfmt and clippy. `bazel run @dbdcx//bazel:rustfmt` formats the code.

The native tests use `dbdcx-driver` to run both functions on three Wasm instances with up to 16 workers.
They check that the extension drops every HTTP request. The scripted tests supply responses in memory.
Only the fakesnow and opt-in live tests use the HTTP client.

- `fakesnow_test` queries [fakesnow](https://github.com/tekumara/fakesnow), a Snowflake on DuckDB. Bazel brings Python
  and the locked packages and starts the server.
- `browser_test_chromium`, `browser_test_firefox` and `browser_test_webkit` query fakesnow from a browser, on the
  browser test host of the SDK. WebKit needs libraries of the system, see `install-webkit-libraries` in the SDK.
- `hyper_test_chromium` runs SQL on the extension in Hyper ([tests/hyper.mjs](../tests/hyper.mjs)), with the hyperdb-wasm
  of the SDK.
- `query_test` has scripted responses for what fakesnow does not do: chunks, slow queries, broken results.
- `live_test` queries a Snowflake account. It runs only on request, uses the warehouse of the user and creates nothing:

```
export SNOWFLAKE_ACCOUNT_URL=https://myorg-myaccount.snowflakecomputing.com SNOWFLAKE_USER=JANE
read -rs SNOWFLAKE_TOKEN && export SNOWFLAKE_TOKEN   # a programmatic access token
export SNOWFLAKE_WAREHOUSE=WH                        # optional, by default that of the user
bazel test //:live_test --test_output=all
# To check only the SQL API transport
bazel test //:live_test --test_filter=jsonv2_types_survive --test_output=errors
```

### How this repository uses the SDK

The SDK is the Bazel module `dbdcx`, pinned to a commit in `MODULE.bazel`. It brings the rule `dbdcx_rust`, the crate
`dbdcx` with its Arrow crates, the test hosts and the lint tests. Bazel reads some things only from the root module, so
this repository repeats them and has to update them with the pin:

- the Rust toolchain and the patch of rules_rust (`MODULE.bazel`, `bazel/patches/`)
- `.bazelversion`, and the flags of `.bazelrc`, e.g. for the isolated crates of the SDK
- the SDK workflow commit in `.github/workflows/build.yml` and `.github/workflows/release.yml`

To change the SDK and the extension together, point Bazel to a local checkout in `.bazelrc.user`, which git ignores:

```
common --override_module=dbdcx=/absolute/path/to/dbdc-extension-sdk
```

Afterwards push the SDK, update `commit` in `MODULE.bazel` and in both workflows, and test without the override.
