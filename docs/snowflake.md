# snowflake

A [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension that queries Snowflake. The table function
`query(sql, account_url, user, token)` runs a `SELECT` statement in Snowflake and returns its result:

1. Planning asks Snowflake for the columns of the statement, without running it. Other statements are refused here.
2. Execution runs the statement and waits for its end.
3. The result arrives as Arrow: the first rows in the response, the rest in chunks of at most 16 MB on the storage of
   the cloud. A morsel generator starts the downloads, up to 10 at the same time like in the Go driver, and hands each
   over as a morsel when its response begins. Workers decode the chunks while they arrive, and the host decides how
   many workers there are, and on which instances. So decoding begins with the first chunk, and downloading does not
   wait for workers. What arrives stays in the host until a worker reads it.

It speaks the protocol of the Snowflake drivers, like the [Go driver](https://github.com/snowflakedb/gosnowflake),
because that returns Arrow. The documented SQL API returns JSON.

## Arguments

| Argument | |
| --- | --- |
| `sql` | The `SELECT` statement |
| `account_url` | E.g. `https://myorg-myaccount.snowflakecomputing.com` |
| `user` | The name that the user logs in with |
| `token` | A [programmatic access token](https://docs.snowflake.com/en/user-guide/programmatic-access-tokens) of the user |
| `warehouse`, `database`, `schema`, `role` | Optional, by default those of the user; also if NULL or empty |

The token is sent only with the login, in its body. It is an argument like the others, and arguments are not secret:
the host may show it in plans, logs and listings.

The host has to grant the origin of `account_url` and that of the storage where Snowflake keeps results of the account,
which `SELECT SYSTEM$ALLOWLIST()` lists as `STAGE`.

## Query federation

A host can also use `query` as a federation driver for the `snowflake` dialect.
For table discovery it sends a table name instead of SQL. The driver quotes each identifier and describes
`SELECT * FROM <table>` in the session selected by the arguments. Pass the exact stored name, e.g. `CUSTOMERS`
for a table created without quotes. A dot in a single identifier is part of the name.

The host can combine sources when every argument after `sql` matches, including the credentials and session defaults.
For example, it can join a discovered table with a raw SELECT and send one statement for execution.
The combined statement has no source plan. The driver describes it once more to enforce the SELECT restriction
and compare its Arrow types with the host's expected types in column order. A mismatch fails before execution.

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

- The extension has not run against a Snowflake account yet, only against fakesnow and scripted responses.
- In a browser, the account and the storage must allow the origin of the page (CORS). The fakesnow of the tests does;
  whether Snowflake does for logins and queries is not known.
- Snowflake does not document the protocol. The login names the Go driver, because the format of results depends on it.
- A query that runs longer than its session token, about an hour, fails: sessions are not renewed.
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

The native tests use `dbdcx-driver` to run `query` on three Wasm instances with up to 16 workers.
They check that the extension drops every HTTP request. The scripted tests supply responses in memory.
Only the fakesnow and opt-in live tests use the HTTP client.

- `fakesnow_test` queries [fakesnow](https://github.com/tekumara/fakesnow), a Snowflake on DuckDB. Bazel brings Python
  and the locked packages and starts the server.
- `browser_test_chromium`, `browser_test_firefox` and `browser_test_webkit` query fakesnow from a browser, on the
  browser test host of the SDK. WebKit needs libraries of the system, see `install-webkit-libraries` in the SDK.
- `query_test` has scripted responses for what fakesnow does not do: chunks, slow queries, broken results.
- `live_test` queries a Snowflake account. It runs only on request, uses the warehouse of the user and creates nothing:

```
export SNOWFLAKE_ACCOUNT_URL=https://myorg-myaccount.snowflakecomputing.com SNOWFLAKE_USER=JANE
read -rs SNOWFLAKE_TOKEN && export SNOWFLAKE_TOKEN   # a programmatic access token
export SNOWFLAKE_WAREHOUSE=WH                        # optional, by default that of the user
bazel test //:live_test --test_output=all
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
