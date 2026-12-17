//! Shared by the tests: runs `query` on the native test host of the SDK.

#![allow(dead_code)]

use dbdcx::arrow_array::RecordBatch;
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx_test_core::functions::table_metadata;
use dbdcx_test_core::scheduler::{Options, Run};
use dbdcx_test_core::{Result, Transport};
use dbdcx_test_native::Runtime;
use dbdcx_test_native::pool::Pool;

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

/// Runs `query` with these arguments after `sql`, by their names. Those that are not given are empty, which the
/// extension takes as left out.
pub fn run(
    transport: &dyn Transport,
    sql: &str,
    arguments: &[(&str, &str)],
    credentials: Option<Credentials>,
) -> Result<Run> {
    let path = std::env::var_os("SNOWFLAKE_WASM").expect("SNOWFLAKE_WASM is set by bazel test");
    let runtime = Runtime::load(&std::fs::read(path).unwrap()).unwrap();
    let mut named = arguments.to_vec();
    if let Some(Credentials { user, token }) = credentials {
        named.extend([("user", user), ("token", token)]);
    }
    let value = |parameter: &str| {
        named
            .iter()
            .find(|(name, _)| *name == parameter)
            .map_or("", |(_, value)| *value)
    };
    let arguments: Vec<&str> = [sql].into_iter().chain(PARAMETERS.map(value)).collect();
    let pool = Pool::new(&runtime, 2).unwrap();
    let options = Options {
        parallelism: 16,
        ..Options::default()
    };
    let metadata = table_metadata("query", &arguments)?;
    let run = pool.run(transport, &metadata, &options)?;
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    Ok(run)
}

pub fn outputs(run: &Run) -> Vec<RecordBatch> {
    let read = |output: &Vec<u8>| StreamReader::try_new(output.as_slice(), None).unwrap().next().unwrap();
    run.outputs.iter().map(|output| read(output).unwrap()).collect()
}
