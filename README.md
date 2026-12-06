# snowflake

An experimental [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension that queries Snowflake.
The table function `query(sql)` runs a `SELECT` statement in Snowflake and returns its result.

```
bazel build //:snowflake   # bazel-bin/snowflake.wasm
bazel test //...
```
