//! `query(sql)` against a Snowflake account. Not part of `bazel test //...`: it needs an account and uses its warehouse.
//! docs/snowflake.md says how to run it.

mod cases;
mod common;

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;

use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::Decimal128Type;
use dbdcx_test_core::coroutine::Run;
use dbdcx_test_core::{HttpRequest, HttpResponse, Result, Transport};
use dbdcx_test_native::client::HttpClient;

use common::{Credentials, outputs};

/// The HTTP client, which counts the requests to other servers than that of the account: the downloads of chunks.
struct Account {
    url: String,
    client: HttpClient,
    downloads: Cell<usize>,
}

impl Transport for Account {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        if !request.url.starts_with(&self.url) {
            self.downloads.set(self.downloads.get() + 1);
        }
        self.client.send(request)
    }
}

impl Account {
    fn from_environment() -> Self {
        Self {
            url: variable("SNOWFLAKE_ACCOUNT_URL"),
            client: HttpClient::default(),
            downloads: Cell::new(0),
        }
    }

    fn run(&self, sql: &str) -> Result<Run> {
        let (user, token) = (variable("SNOWFLAKE_USER"), variable("SNOWFLAKE_TOKEN"));
        let warehouse = std::env::var("SNOWFLAKE_WAREHOUSE").ok();
        let mut settings = vec![("account_url", self.url.as_str())];
        settings.extend(warehouse.as_deref().map(|warehouse| ("warehouse", warehouse)));
        let credentials = Credentials {
            scope: &self.url,
            user: &user,
            token: &token,
        };
        common::run(self, sql, &settings, Some(credentials))
    }
}

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}, see docs/snowflake.md"))
}

#[test]
fn types_survive() {
    let account = Account::from_environment();
    cases::types_survive(&|sql| account.run(sql));
}

#[test]
fn a_query_without_rows_has_no_output() {
    let account = Account::from_environment();
    cases::a_query_without_rows_has_no_output(&|sql| account.run(sql));
}

#[test]
fn a_large_result_is_downloaded_in_chunks() {
    const ROWS: i128 = 1_000_000;
    let account = Account::from_environment();
    // About 60 MB that hardly compress
    let sql = format!(
        "SELECT ROW_NUMBER() OVER (ORDER BY SEQ8()) AS N, RANDSTR(50, RANDOM()) AS S FROM TABLE(GENERATOR(ROWCOUNT => {ROWS}))"
    );
    let run = account.run(&sql).unwrap();
    let sum: i128 = outputs(&run)
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<Decimal128Type>().values().to_vec())
        .sum();
    assert_eq!(run.reports.iter().map(|r| r.progress).sum::<u64>(), ROWS as u64);
    assert_eq!(sum, ROWS * (ROWS + 1) / 2, "every row arrives once");
    assert!(account.downloads.get() > 1, "{} chunks", account.downloads.get());
    println!("{} chunks, up to {} at once", account.downloads.get(), run.max_waiting);
}
