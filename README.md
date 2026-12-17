<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="misc/logo/wordmark-dark-theme.svg">
    <img src="misc/logo/wordmark-light-theme.svg" alt="Database.com" width="320">
  </picture>
</p>
<p align="center"><strong>Snowflake</strong></p>

---

A [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension that queries Snowflake: `query(sql, account_url,
user, token)` runs a `SELECT` statement and returns its result. [More](docs/snowflake.md).

```sh
bazel build //:snowflake   # bazel-bin/snowflake.wasm
bazel test //...
```

`dbdcx.yaml` declares the extension. A tag `v<version>` publishes a signed release, with the workflow of the SDK.
