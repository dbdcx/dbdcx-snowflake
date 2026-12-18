//! Shared by the tests: runs `query` through `dbdcx-driver`.

#![allow(dead_code)]

use std::sync::LazyLock;

use dbdcx_driver::{Argument, Call, Extension, Host, Kind, Output, Result};

static SNOWFLAKE: LazyLock<Extension> = LazyLock::new(|| {
    let path = std::env::var_os("SNOWFLAKE_WASM").expect("SNOWFLAKE_WASM is set by bazel test");
    Extension::load_file(path).unwrap()
});

pub const USER: &str = "JANE";
pub const TOKEN: &str = "the-access-token";

/// The arguments `user` and `token` of a call.
#[derive(Clone, Copy)]
pub struct Credentials<'a> {
    pub user: &'a str,
    pub token: &'a str,
}

impl Credentials<'_> {
    /// What the servers of the tests accept.
    pub fn fake() -> Self {
        Self {
            user: USER,
            token: TOKEN,
        }
    }
}

/// The parameters of `query` after `sql`, in their order.
const PARAMETERS: [&str; 7] = [
    "account_url",
    "user",
    "token",
    "warehouse",
    "database",
    "schema",
    "role",
];

/// Runs `query` with these arguments after `sql`, by their names. Those that are not given are NULL, and the optional
/// ones at the end are left out.
pub fn run(host: &dyn Host, sql: &str, arguments: &[(&str, &str)], credentials: Option<Credentials>) -> Result<Output> {
    let mut named = arguments.to_vec();
    if let Some(Credentials { user, token }) = credentials {
        named.extend([("user", user), ("token", token)]);
    }
    let argument = |parameter: &str| match named.iter().find(|(name, _)| *name == parameter) {
        Some((_, value)) => Argument::Text(value.to_string()),
        None => Argument::Null,
    };
    let mut call = Call::new(Kind::Table, "query");
    call.arguments = [Argument::Text(sql.into())]
        .into_iter()
        .chain(PARAMETERS.map(argument))
        .collect();
    // sql, account_url, user and token are required
    while call.arguments.len() > 4 && matches!(call.arguments.last(), Some(Argument::Null)) {
        call.arguments.pop();
    }
    // Workers waiting for a chunk leave their instance free for another download.
    call.parallelism = 16;
    let output = SNOWFLAKE.session(3)?.run(&call, host)?;
    assert_eq!(output.live_http_requests, 0, "every request was dropped");
    Ok(output)
}
