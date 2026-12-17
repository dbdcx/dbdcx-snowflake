# snowflake

An experimental [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension that queries Snowflake.
The table function `query(sql, account_url, user, token)` runs a `SELECT` statement in Snowflake and returns its result.

```
bazel build //:snowflake   # bazel-bin/snowflake.wasm
bazel test //...
```

`dbdcx.yaml` declares the extension: its title, description, version, functions and examples, which the build writes
into the file. A tag `v<version>` of it publishes the file, signed with an attestation of GitHub, in the release of the
tag as `dbdcx-snowflake-wasm32-wasip1.wasm`. Every commit of main has the file too, unsigned, as an artifact of its run of the
workflow Build. Both workflows are that of the SDK (`.github/workflows/extension.yml`).
