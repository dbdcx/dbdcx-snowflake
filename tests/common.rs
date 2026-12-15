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

/// The settings `user` and `token` of a call.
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

pub fn run(
    transport: &dyn Transport,
    sql: &str,
    settings: &[(&str, &str)],
    credentials: Option<Credentials>,
) -> Result<Run> {
    let path = std::env::var_os("SNOWFLAKE_WASM").expect("SNOWFLAKE_WASM is set by bazel test");
    let runtime = Runtime::load(&std::fs::read(path).unwrap()).unwrap();
    let mut settings = settings.to_vec();
    if let Some(Credentials { user, token }) = credentials {
        settings.extend([("user", user), ("token", token)]);
    }
    let pool = Pool::new(&runtime, 2).unwrap();
    let options = Options {
        parallelism: 16,
        ..Options::default()
    };
    let metadata = table_metadata("query", &[sql], &settings)?;
    let run = pool.run(transport, &metadata, &options)?;
    assert_eq!(runtime.http().lock().unwrap().live(), 0, "every request was dropped");
    Ok(run)
}

pub fn outputs(run: &Run) -> Vec<RecordBatch> {
    let read = |output: &Vec<u8>| StreamReader::try_new(output.as_slice(), None).unwrap().next().unwrap();
    run.outputs.iter().map(|output| read(output).unwrap()).collect()
}
