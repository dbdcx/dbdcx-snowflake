//! `query(sql)` against fakesnow (https://github.com/tekumara/fakesnow), which speaks the protocol of the drivers and
//! returns Arrow. It never splits a result into chunks: tests/query.rs does.

mod cases;
mod common;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use dbdcx::arrow_array::Array;
use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::Decimal128Type;
use dbdcx::arrow_schema::DataType;
use dbdcx_test_core::Result;
use dbdcx_test_core::coroutine::Run;
use dbdcx_test_native::client::HttpClient;

use common::{Credentials, outputs};

/// A fakesnow server of its own; it ends when its stdin is closed.
struct Fakesnow {
    process: Child,
    url: String,
}

impl Fakesnow {
    fn start() -> Self {
        let server = std::env::var_os("FAKESNOW").expect("FAKESNOW is set by bazel test");
        let mut process = Command::new(server)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        // The server prints its port, or ends
        let mut port = String::new();
        let mut output = BufReader::new(process.stdout.take().unwrap());
        while port.trim().parse::<u16>().is_err() {
            port.clear();
            assert_ne!(output.read_line(&mut port).unwrap(), 0, "fakesnow did not start");
        }
        let url = format!("http://127.0.0.1:{}", port.trim());
        Self { process, url }
    }

    fn run(&self, sql: &str, settings: &[(&str, &str)]) -> Result<Run> {
        let settings = [&[("account_url", self.url.as_str())], settings].concat();
        common::run(
            &HttpClient::default(),
            sql,
            &settings,
            Some(Credentials::fake(&self.url)),
        )
    }
}

impl Drop for Fakesnow {
    fn drop(&mut self) {
        drop(self.process.stdin.take());
        let _ = self.process.wait();
    }
}

#[test]
fn a_table_is_queried_in_the_context_of_the_settings() {
    let fakesnow = Fakesnow::start();
    let settings = [("database", "LAKE"), ("schema", "SALES")];
    let run = fakesnow
        .run("SELECT ID, PRICE FROM ORDERS ORDER BY ID", &settings)
        .unwrap();
    assert_eq!(run.description.columns, ["ID", "PRICE"]);
    let outputs = outputs(&run);
    let [output] = outputs.as_slice() else {
        panic!("expected one output: {run:?}");
    };
    let (ids, prices) = (output.column(0), output.column(1));
    assert_eq!(ids.data_type(), &DataType::Decimal128(38, 0));
    assert_eq!(ids.as_primitive::<Decimal128Type>().values(), &[1, 2, 3]);
    assert_eq!(prices.data_type(), &DataType::Decimal128(10, 2));
    let prices: Vec<_> = prices.as_primitive::<Decimal128Type>().iter().collect();
    assert_eq!(prices, [Some(999), Some(50), None]);
}

#[test]
fn types_survive() {
    let fakesnow = Fakesnow::start();
    cases::types_survive(&|sql| fakesnow.run(sql, &[]));
}

#[test]
fn many_rows_become_many_outputs() {
    let sql = "SELECT SEQ4() AS N FROM TABLE(GENERATOR(ROWCOUNT => 100000)) -- a comment";
    let run = Fakesnow::start().run(sql, &[]).unwrap();
    let outputs = outputs(&run);
    let values =
        |batch: &dbdcx::arrow_array::RecordBatch| batch.column(0).as_primitive::<Decimal128Type>().values().to_vec();
    let mut numbers: Vec<i128> = outputs.iter().flat_map(values).collect();
    numbers.sort();
    assert_eq!(numbers, (0..100_000).collect::<Vec<_>>());
    assert!(outputs.len() > 1);
}

#[test]
fn a_query_without_rows_has_no_output() {
    let fakesnow = Fakesnow::start();
    cases::a_query_without_rows_has_no_output(&|sql| fakesnow.run(sql, &[]));
}

#[test]
fn errors_are_reported_when_the_query_is_planned() {
    let fakesnow = Fakesnow::start();
    let error = fakesnow.run("SELECT * FROM LAKE.SALES.MISSING", &[]).unwrap_err();
    assert!(
        error.0.contains("Snowflake error 002003") && error.0.contains("MISSING"),
        "{error:?}"
    );
    let error = fakesnow.run("SHOW TABLES", &[]).unwrap_err();
    assert!(error.0.contains("only SELECT statements"), "{error:?}");
}
