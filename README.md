<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="misc/logo/banner-dark-theme.svg">
    <img src="misc/logo/banner-light-theme.svg" alt="dbdcx" width="180">
  </picture>
</p>
<p align="center"><strong>Snowflake</strong></p>

---

A [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension with two Snowflake table functions.
Use `snowflake_arrow` for the connector protocol or `snowflake_jsonv2` for the SQL API in browsers.
Both support federated queries. [Arguments and examples](docs/snowflake.md).

```sh
bazel build //:snowflake   # bazel-bin/snowflake.wasm
bazel test //...
```

`dbdcx.yaml` declares the extension. A tag `v<version>` publishes a signed release, with the workflow of the SDK.
