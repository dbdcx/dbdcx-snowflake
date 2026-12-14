//! Shared by the tests: runs `query(sql)` on the native test host of the SDK.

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
const BINDING: u32 = 7;

/// The secret of a call, for requests to URLs that start with the scope.
#[derive(Clone, Copy)]
pub struct Credentials<'a> {
    pub scope: &'a str,
    pub user: &'a str,
    pub token: &'a str,
}

impl<'a> Credentials<'a> {
    /// What the servers of the tests accept.
    pub fn fake(scope: &'a str) -> Self {
        Self {
            scope,
            user: USER,
            token: TOKEN,
        }
    }
}

pub fn run(
    transport: &dyn Transport,
    sql: &str,
    settings: &[(&str, &str)],
    credentials: Option<Credentials>,
) -> Result<Run> {
    let path = std::env::var_os("SNOWFLAKE_WASM").expect("SNOWFLAKE_WASM is set by bazel test");
    let runtime = Runtime::load(&std::fs::read(path).unwrap()).unwrap();
    let mut secrets = vec![];
    if let Some(Credentials { scope, user, token }) = credentials {
        let fields = [("user", user), ("token", token)];
        runtime.secrets().lock().unwrap().bind(BINDING, scope, &fields);
        secrets.push(("token", BINDING));
    }
    let pool = Pool::new(&runtime, 2).unwrap();
    let options = Options {
        parallelism: 16,
        ..Options::default()
    };
    let metadata = table_metadata("query", &[sql], settings, &secrets)?;
    let run = pool.run(transport, &metadata, &options)?;
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    pool.release().unwrap();
    Ok(run)
}

pub fn outputs(run: &Run) -> Vec<RecordBatch> {
    let read = |output: &Vec<u8>| StreamReader::try_new(output.as_slice(), None).unwrap().next().unwrap();
    run.outputs.iter().map(|output| read(output).unwrap()).collect()
}
