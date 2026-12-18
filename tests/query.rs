//! Both functions against a Snowflake of scripted responses: what fakesnow does not do (tests/fakesnow.rs). The responses
//! are what the Go driver of Snowflake reads, https://github.com/snowflakedb/gosnowflake.

mod common;

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::io::Write;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use dbdcx::arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, RecordBatch, StringArray, StructArray,
};
use dbdcx::arrow_buffer::NullBuffer;
use dbdcx::arrow_ipc::writer::StreamWriter;
use dbdcx::arrow_schema::{DataType, Field, Fields};
use dbdcx_driver::{Host, HttpRequest, HttpResponse, Output, Result};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Value, json};

use common::Credentials;

const URL: &str = "https://myorg-myaccount.snowflakecomputing.com";
const STORAGE: &str = "https://storage.example.com/results";
const SELECT: i64 = 0x1000;

/// Holds chunks until `needed` of them were requested.
#[derive(Default)]
struct Gate {
    needed: usize,
    requested: usize,
    waiting: Vec<Waker>,
}

/// A Snowflake with the result of one query.
struct Snowflake {
    statement_type: i64,
    /// `rowtype` of the result when the query is planned
    planned: Value,
    /// `rowtype` of the result when the query runs, if it differs
    executed: Option<Value>,
    /// The Arrow streams of the result with their rows: the first is in the response, the others are chunks
    parts: Vec<(u64, Vec<u8>)>,
    /// What the response says about the headers of chunks
    chunk_headers: Value,
    /// How often the running query answers that it is not done yet
    in_progress: Cell<usize>,
    /// The response to every login
    login_failure: Option<Value>,
    gate: Rc<RefCell<Gate>>,
    requests: RefCell<Vec<HttpRequest>>,
}

impl Snowflake {
    fn new(planned: Value, parts: Vec<(u64, Vec<u8>)>) -> Self {
        Self {
            statement_type: SELECT,
            planned,
            executed: None,
            parts,
            chunk_headers: json!({}),
            in_progress: Cell::new(0),
            login_failure: None,
            gate: Rc::default(),
            requests: RefCell::default(),
        }
    }

    /// The requests whose URL contains `part`.
    fn requests(&self, part: &str) -> Vec<HttpRequest> {
        let requests = self.requests.borrow();
        requests.iter().filter(|r| r.url.contains(part)).cloned().collect()
    }

    fn result(&self) -> Value {
        let chunk = |(chunk, (rows, stream)): (usize, &(u64, Vec<u8>))| json!({"url": format!("{STORAGE}/{chunk}?signature=s"), "rowCount": rows, "uncompressedSize": stream.len()});
        let first = self
            .parts
            .first()
            .map(|(_, stream)| stream.as_slice())
            .unwrap_or_default();
        let mut data = json!({
            "rowtype": self.executed.as_ref().unwrap_or(&self.planned),
            "statementTypeId": self.statement_type,
            "queryResultFormat": "arrow",
            "total": self.parts.iter().map(|(rows, _)| rows).sum::<u64>(),
            "rowsetBase64": BASE64_STANDARD.encode(first),
            "chunks": self.parts.iter().enumerate().skip(1).map(chunk).collect::<Vec<_>>(),
        });
        let data_fields = data.as_object_mut().unwrap();
        data_fields.extend(self.chunk_headers.as_object().unwrap().clone());
        data
    }

    fn respond(&self, request: &HttpRequest) -> Vec<u8> {
        if let Some(chunk) = request.url.strip_prefix(STORAGE) {
            let chunk = chunk.trim_start_matches('/').split('?').next().unwrap();
            return self.parts[chunk.parse::<usize>().unwrap()].1.clone();
        }
        let path = request.url.strip_prefix(URL).expect("a request to another origin");
        let success = |data: Value| json!({"data": data, "code": null, "message": null, "success": true});
        let body: Value = serde_json::from_slice(&request.body).unwrap_or_default();
        let response = match path.split('?').next().unwrap() {
            "/session/v1/login-request" => match &self.login_failure {
                Some(failure) => failure.clone(),
                None => success(json!({"token": "session-token", "masterToken": "m"})),
            },
            "/session" => success(Value::Null),
            "/queries/v1/query-request" if body["describeOnly"] == json!(true) => success(json!({
                "rowtype": self.planned,
                "statementTypeId": self.statement_type,
            })),
            "/queries/v1/query-request" | "/queries/42/result" => match self.in_progress.get() {
                0 => success(self.result()),
                left => {
                    self.in_progress.set(left - 1);
                    let data = json!({"getResultUrl": "/queries/42/result", "queryId": "42"});
                    json!({"data": data, "code": "333333", "message": "in progress", "success": true})
                }
            },
            other => panic!("unexpected request to {other}"),
        };
        response.to_string().into_bytes()
    }
}

impl Host for Snowflake {
    fn start_http(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        let body = self.respond(&request);
        let chunk = request.url.starts_with(STORAGE);
        if chunk {
            let mut gate = self.gate.borrow_mut();
            gate.requested += 1;
            if gate.requested >= gate.needed {
                gate.waiting.drain(..).for_each(Waker::wake);
            }
        }
        self.requests.borrow_mut().push(request);
        let gate = self.gate.clone();
        Ok(Box::pin(async move {
            poll_fn(|cx| {
                let mut gate = gate.borrow_mut();
                if !chunk || gate.requested >= gate.needed {
                    return Poll::Ready(());
                }
                gate.waiting.push(cx.waker().clone());
                Poll::Pending
            })
            .await;
            HttpResponse {
                status: 200,
                headers: vec![],
                body,
            }
        }))
    }
}

fn header(request: &HttpRequest, name: &str) -> Option<String> {
    let mut headers = request.headers.iter();
    headers.find(|(n, _)| n == name).map(|(_, value)| value.clone())
}

fn run(snowflake: &Snowflake, sql: &str) -> Result<Output> {
    common::run(
        snowflake,
        "snowflake_arrow",
        sql,
        &[("account_url", URL)],
        Some(Credentials::fake()),
    )
}

fn stream(batches: &[RecordBatch]) -> Vec<u8> {
    let mut stream = Vec::new();
    let mut writer = StreamWriter::try_new(&mut stream, &batches[0].schema()).unwrap();
    batches.iter().for_each(|batch| writer.write(batch).unwrap());
    writer.finish().unwrap();
    drop(writer);
    stream
}

fn compressed(stream: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(stream).unwrap();
    encoder.finish().unwrap()
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(name, array)| (name, array, true))).unwrap()
}

fn numbers(values: std::ops::Range<i64>) -> RecordBatch {
    batch(vec![("N", Arc::new(Int64Array::from_iter_values(values)))])
}

fn number_type() -> Value {
    json!([{"name": "N", "type": "fixed", "precision": 38, "scale": 0, "length": null, "nullable": true}])
}

/// The values of the column N of every output, sorted.
fn output_numbers(result: &Output) -> Vec<i128> {
    let batches = result.batches().unwrap();
    let mut numbers: Vec<_> = batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<Decimal128Type>().values().to_vec())
        .collect();
    numbers.sort();
    numbers
}

/// A timestamp of Snowflake with a NULL in its second row.
fn timestamp(parts: Vec<(&str, ArrayRef)>) -> ArrayRef {
    let field = |(name, array): &(&str, ArrayRef)| Field::new(*name, array.data_type().clone(), false);
    let fields: Fields = parts.iter().map(field).collect();
    let arrays = parts.into_iter().map(|(_, array)| array).collect();
    Arc::new(StructArray::new(
        fields,
        arrays,
        Some(NullBuffer::from(vec![true, false])),
    ))
}

#[test]
fn every_type_becomes_a_type_of_the_contract() {
    // One microsecond and a half before the epoch, and NULL
    let seconds = || Arc::new(Int64Array::from(vec![-1, 0])) as ArrayRef;
    let fractions = || Arc::new(Int32Array::from(vec![999_998_500, 0])) as ArrayRef;
    let timezones = || Arc::new(Int32Array::from(vec![1500, 1440])) as ArrayRef;
    let columns: Vec<(&str, Value, ArrayRef)> = vec![
        (
            "PRICE",
            json!({"type": "fixed", "precision": 10, "scale": 2}),
            Arc::new(Int16Array::from(vec![Some(-1234), None])),
        ),
        (
            "COUNT",
            json!({"type": "fixed", "precision": 38, "scale": 0}),
            Arc::new(Int8Array::from(vec![Some(5), None])),
        ),
        (
            "RATIO",
            json!({"type": "real"}),
            Arc::new(Float64Array::from(vec![Some(0.5), None])),
        ),
        (
            "FLAG",
            json!({"type": "boolean"}),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
        ),
        (
            "NAME",
            json!({"type": "text", "length": 10}),
            Arc::new(StringArray::from(vec![Some("Zoë"), None])),
        ),
        (
            "BYTES",
            json!({"type": "binary"}),
            Arc::new(BinaryArray::from(vec![Some(b"\x00\xff".as_slice()), None])),
        ),
        (
            "DAY",
            json!({"type": "date"}),
            Arc::new(Date32Array::from(vec![Some(18262), None])),
        ),
        (
            "TIME3",
            json!({"type": "time", "scale": 3}),
            Arc::new(Int32Array::from(vec![Some(1_500), None])),
        ),
        (
            "TIME9",
            json!({"type": "time", "scale": 9}),
            Arc::new(Int64Array::from(vec![Some(1_500_000_999), None])),
        ),
        (
            "NTZ3",
            json!({"type": "timestamp_ntz", "scale": 3}),
            Arc::new(Int64Array::from(vec![Some(-1), None])),
        ),
        (
            "NTZ9",
            json!({"type": "timestamp_ntz", "scale": 9}),
            timestamp(vec![("epoch", seconds()), ("fraction", fractions())]),
        ),
        (
            "LTZ9",
            json!({"type": "timestamp_ltz", "scale": 9}),
            timestamp(vec![("epoch", seconds()), ("fraction", fractions())]),
        ),
        (
            "TZ3",
            json!({"type": "timestamp_tz", "scale": 3}),
            timestamp(vec![("epoch", seconds()), ("timezone", timezones())]),
        ),
        (
            "TZ9",
            json!({"type": "timestamp_tz", "scale": 9}),
            timestamp(vec![
                ("epoch", seconds()),
                ("fraction", fractions()),
                ("timezone", timezones()),
            ]),
        ),
        (
            "JSON",
            json!({"type": "variant"}),
            Arc::new(StringArray::from(vec![Some("{\"a\": 1}"), None])),
        ),
    ];
    let row_type = columns.iter().map(|(name, column, _)| {
        let mut column = column.clone();
        column["name"] = json!(name);
        column
    });
    let arrays = columns.iter().map(|(name, _, array)| (*name, array.clone()));
    let snowflake = Snowflake::new(row_type.collect(), vec![(2, stream(&[batch(arrays.collect())]))]);
    let result = run(&snowflake, "SELECT * FROM t").unwrap();

    let names: Vec<_> = columns.iter().map(|(name, ..)| *name).collect();
    assert_eq!(result.columns(), names);
    let output = result.one_batch().unwrap();
    let column = |name: &str| output.column_by_name(name).unwrap().clone();
    let data_type = |name: &str| column(name).data_type().clone();
    for name in names {
        assert!(
            column(name).is_valid(0) && column(name).is_null(1),
            "{name} has a value and a NULL"
        );
    }
    assert_eq!(data_type("PRICE"), DataType::Decimal128(10, 2));
    assert_eq!(column("PRICE").as_primitive::<Decimal128Type>().value(0), -1234);
    assert_eq!(data_type("COUNT"), DataType::Decimal128(38, 0));
    assert_eq!(column("COUNT").as_primitive::<Decimal128Type>().value(0), 5);
    assert_eq!(column("RATIO").as_primitive::<Float64Type>().value(0), 0.5);
    assert!(column("FLAG").as_boolean().value(0));
    assert_eq!(column("NAME").as_string::<i32>().value(0), "Zoë");
    assert_eq!(column("BYTES").as_binary::<i32>().value(0), b"\x00\xff");
    assert_eq!(column("DAY").as_primitive::<Date32Type>().value(0), 18262);
    for (name, expected) in [("TIME3", 1_500_000), ("TIME9", 1_500_000)] {
        assert_eq!(
            column(name).as_primitive::<Time64MicrosecondType>().value(0),
            expected,
            "{name}"
        );
    }
    let timestamps = [
        ("NTZ3", -1_000, None),
        // Rounded down to microseconds
        ("NTZ9", -2, None),
        ("LTZ9", -2, Some("Utc")),
        ("TZ3", -1_000, Some("Utc")),
        ("TZ9", -2, Some("Utc")),
    ];
    for (name, expected, timezone) in timestamps {
        let values = column(name);
        let values = values.as_primitive::<TimestampMicrosecondType>();
        assert_eq!((values.value(0), values.timezone()), (expected, timezone), "{name}");
    }
    let schema = output.schema();
    assert_eq!(schema.field_with_name("JSON").unwrap().metadata()["dbdcx:type"], "JSON");
}

#[test]
fn chunks_are_downloaded_in_parallel() {
    let mut parts = vec![
        (10, stream(&[numbers(0..10)])),
        // More rows than an output has, in two batches
        (40_000, stream(&[numbers(10..39_000), numbers(39_000..40_010)])),
        (10, compressed(&stream(&[numbers(40_010..40_020)]))),
    ];
    parts.extend((0..10).map(|chunk| (1, stream(&[numbers(40_020 + chunk..40_021 + chunk)]))));
    let mut snowflake = Snowflake::new(number_type(), parts);
    snowflake.chunk_headers = json!({"chunkHeaders": {"x-encryption": "key"}, "qrmk": "unused"});
    // 10 of the 12 chunks have to be requested before one is answered: otherwise this test hangs
    snowflake.gate.borrow_mut().needed = 10;
    let result = run(&snowflake, "SELECT n FROM t").unwrap();

    assert_eq!(output_numbers(&result), (0..40_030).collect::<Vec<_>>());
    assert!(
        result
            .batches()
            .unwrap()
            .iter()
            .all(|batch| batch.num_rows() <= 16 * 1024)
    );
    assert_eq!(result.progress(), 40_030);
    assert!(
        result.run.max_waiting <= 10,
        "at most 10 chunks are in flight: {}",
        result.run.max_waiting
    );
    let chunks = snowflake.requests(STORAGE);
    assert_eq!(chunks.len(), 12, "every chunk is requested once");
    for chunk in chunks {
        assert_eq!(header(&chunk, "x-encryption").as_deref(), Some("key"));
        assert_eq!(
            header(&chunk, "Authorization"),
            None,
            "the storage must not get the session"
        );
    }
}

/// The heap of the extension has 64 MiB. Chunks have at most 16 MB before compression.
#[test]
fn chunks_do_not_have_to_fit_into_the_heap() {
    const CHUNKS: i64 = 10;
    const BATCHES: i64 = 32;
    const ROWS: i64 = 64 * 1024;
    let chunk = |chunk: i64| {
        let batches =
            (0..BATCHES).map(|batch| numbers(ROWS * (chunk * BATCHES + batch)..ROWS * (chunk * BATCHES + batch + 1)));
        let stream = stream(&batches.collect::<Vec<_>>());
        assert!(stream.len() >= 16_000_000);
        // Plain chunks fill the heap when they arrive, compressed ones when they are decompressed
        let stream = if chunk % 2 == 0 { stream } else { compressed(&stream) };
        ((BATCHES * ROWS) as u64, stream)
    };
    let first = (0, vec![]);
    let snowflake = Snowflake::new(
        number_type(),
        std::iter::once(first).chain((0..CHUNKS).map(chunk)).collect(),
    );
    snowflake.gate.borrow_mut().needed = CHUNKS as usize;
    let result = run(&snowflake, "SELECT n FROM t").unwrap();
    let rows = CHUNKS * BATCHES * ROWS;
    let sum: i128 = result
        .batches()
        .unwrap()
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<Decimal128Type>().values().to_vec())
        .sum();
    assert_eq!(result.progress(), rows as u64);
    assert_eq!(sum, i128::from(rows) * i128::from(rows - 1) / 2);
}

#[test]
fn a_chunk_that_ends_early_fails() {
    let complete = stream(&[numbers(0..1000)]);
    for chunk in [complete[..complete.len() / 2].to_vec(), {
        let compressed = compressed(&complete);
        compressed[..compressed.len() / 2].to_vec()
    }] {
        let snowflake = Snowflake::new(number_type(), vec![(0, vec![]), (1000, chunk)]);
        let error = run(&snowflake, "SELECT n FROM t").unwrap_err();
        assert!(error.0.contains("a part is not an Arrow stream"), "{error:?}");
    }
}

#[test]
fn chunks_without_headers_use_the_key_of_the_result() {
    let first = (1, stream(&[numbers(0..1)]));
    let mut snowflake = Snowflake::new(number_type(), vec![first, (1, stream(&[numbers(1..2)]))]);
    snowflake.chunk_headers = json!({"qrmk": "the-key"});
    let result = run(&snowflake, "SELECT n FROM t").unwrap();
    assert_eq!(output_numbers(&result), [0, 1]);
    let chunks = snowflake.requests(STORAGE);
    let encryption = |name: &str| header(&chunks[0], &format!("x-amz-server-side-encryption-customer-{name}"));
    assert_eq!(encryption("algorithm").as_deref(), Some("AES256"));
    assert_eq!(encryption("key").as_deref(), Some("the-key"));
}

#[test]
fn every_statement_has_a_session_of_its_own() {
    let snowflake = Snowflake::new(number_type(), vec![(1, stream(&[numbers(0..1)]))]);
    let arguments = [
        ("account_url", "https://myorg-myaccount.snowflakecomputing.com/"),
        ("warehouse", "WH & more"),
        ("database", ""),
        ("role", "ANALYST"),
    ];
    common::run(
        &snowflake,
        "snowflake_arrow",
        "SELECT n FROM t",
        &arguments,
        Some(Credentials::fake()),
    )
    .unwrap();

    // Planning and execution: a login, a statement, the end of the session
    let paths = ["/session/v1/login-request", "/queries/v1/query-request", "/session"];
    let requests = snowflake.requests.borrow();
    let path = |request: &HttpRequest| request.url[URL.len()..].split('?').next().unwrap().to_owned();
    assert_eq!(requests.iter().map(path).collect::<Vec<_>>(), [paths, paths].concat());
    for request in requests.iter() {
        let text = String::from_utf8_lossy(&request.body);
        let login = path(request) == paths[0];
        assert_eq!(
            text.contains(common::TOKEN),
            login,
            "only the login has the access token"
        );
        let session = (!login).then(|| "Snowflake Token=\"session-token\"".to_owned());
        assert_eq!(header(request, "Authorization"), session);
    }
    let login: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(login["data"]["LOGIN_NAME"], common::USER);
    assert_eq!(login["data"]["AUTHENTICATOR"], "PROGRAMMATIC_ACCESS_TOKEN");
    assert_eq!(login["data"]["ACCOUNT_NAME"], "myorg-myaccount");
    assert!(
        requests[0].url.ends_with("&warehouse=WH%20%26%20more&roleName=ANALYST"),
        "{}",
        requests[0].url
    );
    let statement = |request: &HttpRequest| {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        (body["sqlText"].clone(), body["describeOnly"].clone())
    };
    assert_eq!(statement(&requests[1]), (json!("SELECT n FROM t"), json!(true)));
    assert_eq!(statement(&requests[4]), (json!("SELECT n FROM t"), json!(false)));
    assert!(requests[2].url.contains("delete=true"));
}

#[test]
fn a_long_query_is_awaited() {
    let snowflake = Snowflake::new(number_type(), vec![(3, stream(&[numbers(0..3)]))]);
    snowflake.in_progress.set(3);
    let result = run(&snowflake, "SELECT n FROM t").unwrap();
    assert_eq!(output_numbers(&result), [0, 1, 2]);
    assert_eq!(
        snowflake.requests("/queries/v1/query-request").len(),
        2,
        "planned and submitted once"
    );
    assert_eq!(snowflake.requests("/queries/42/result").len(), 3);
}

#[test]
fn other_statements_are_not_executed() {
    let mut snowflake = Snowflake::new(number_type(), vec![]);
    snowflake.statement_type = 0x3000;
    let error = run(&snowflake, "DELETE FROM t").unwrap_err();
    assert!(error.0.contains("only SELECT statements"), "{error:?}");
    let statements = snowflake.requests("/queries/v1/query-request");
    assert_eq!(statements.len(), 1, "it was only described");
    assert_eq!(snowflake.requests("/session?").len(), 1, "the session was closed");
}

#[test]
fn a_failed_login_is_reported_without_the_token() {
    let mut snowflake = Snowflake::new(number_type(), vec![]);
    let message = "Programmatic access token is invalid.";
    snowflake.login_failure = Some(json!({"data": null, "code": "394400", "message": message, "success": false}));
    let error = run(&snowflake, "SELECT n FROM t").unwrap_err();
    assert!(
        error.0.contains(&format!("Snowflake error 394400: {message}")),
        "{error:?}"
    );
    assert!(!error.0.contains(common::TOKEN));
}

#[test]
fn a_result_that_does_not_fit_the_plan_fails() {
    let mut snowflake = Snowflake::new(number_type(), vec![]);
    snowflake.executed = Some(json!([{"name": "N", "type": "text"}]));
    let error = run(&snowflake, "SELECT n FROM t").unwrap_err();
    assert!(error.0.contains("changed since it was planned"), "{error:?}");

    let truncated = (5, stream(&[numbers(0..4)]));
    let snowflake = Snowflake::new(number_type(), vec![(1, stream(&[numbers(0..1)])), truncated]);
    let error = run(&snowflake, "SELECT n FROM t").unwrap_err();
    assert!(error.0.contains("part 1 has 4 rows instead of 5"), "{error:?}");
}

#[test]
fn the_account_and_the_login_are_required() {
    let snowflake = Snowflake::new(number_type(), vec![]);
    let error = common::run(
        &snowflake,
        "snowflake_arrow",
        "SELECT 1",
        &[],
        Some(Credentials::fake()),
    )
    .unwrap_err();
    assert!(error.0.contains("query needs account_url"), "{error:?}");
    let arguments = [("account_url", URL)];
    let error = common::run(&snowflake, "snowflake_arrow", "SELECT 1", &arguments, None).unwrap_err();
    assert!(error.0.contains("query needs user"), "{error:?}");
    let arguments = [("account_url", URL), ("user", common::USER)];
    let error = common::run(&snowflake, "snowflake_arrow", "SELECT 1", &arguments, None).unwrap_err();
    assert!(error.0.contains("query needs token"), "{error:?}");
    assert!(snowflake.requests.borrow().is_empty());
}

struct SqlApi {
    next: Cell<usize>,
    failure: bool,
}

impl Host for SqlApi {
    fn start_http(&self, request: HttpRequest) -> Result<Pin<Box<dyn Future<Output = HttpResponse>>>> {
        let step = self.next.get();
        self.next.set(step + 1);
        assert!(request.url.starts_with(&format!("{URL}/api/v2/statements")));
        assert!(!request.url.contains(common::TOKEN));
        assert_eq!(
            header(&request, "Authorization"),
            Some(format!("Bearer {}", common::TOKEN))
        );
        assert_eq!(
            header(&request, "X-Snowflake-Authorization-Token-Type").as_deref(),
            Some("PROGRAMMATIC_ACCESS_TOKEN")
        );
        let id = "01020304-2222-3333-4444-550011223344";
        let result = |rows, data: Value| {
            json!({
                "resultSetMetaData": {
                    "numRows":rows, "format":"jsonv2", "rowType":[{"name":"N","type":"fixed","precision":38,"scale":0}],
                    "partitionInfo":[{"rowCount":rows}]
                },
                "statementHandle":id, "data":data
            })
        };
        let (status, body) = if self.failure {
            (
                401,
                json!({"code":"390146", "message":format!("rejected {}", common::TOKEN)}),
            )
        } else if step == 1 {
            assert_eq!(request.method, "GET");
            assert_eq!(request.url, format!("{URL}/api/v2/statements/{id}"));
            (200, result(0, json!([])))
        } else {
            assert_eq!(request.method, "POST");
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            assert_eq!(body["database"], "LAKE");
            assert_eq!(body["schema"], "SALES");
            assert_eq!(body["warehouse"], "WH");
            assert_eq!(body["role"], "ANALYST");
            assert!(!body.to_string().contains(common::TOKEN));
            if step == 0 {
                assert!(body["statement"].as_str().unwrap().ends_with("LIMIT 0"));
                (
                    202,
                    json!({"statementHandle":id, "statementStatusUrl":"https://other.invalid/token"}),
                )
            } else {
                assert_eq!(body["statement"], "SELECT N FROM ORDERS");
                (200, result(1, json!([["99999999999999999999999999999999999999"]])))
            }
        };
        Ok(Box::pin(async move {
            HttpResponse {
                status,
                headers: vec![],
                body: body.to_string().into_bytes(),
            }
        }))
    }
}

fn run_jsonv2(host: &SqlApi) -> Result<Output> {
    common::run(
        host,
        "snowflake_jsonv2",
        "SELECT N FROM ORDERS",
        &[
            ("account_url", URL),
            ("warehouse", "WH"),
            ("database", "LAKE"),
            ("schema", "SALES"),
            ("role", "ANALYST"),
        ],
        Some(Credentials::fake()),
    )
}

#[test]
fn jsonv2_polls_on_the_account_origin() {
    let host = SqlApi {
        next: Cell::new(0),
        failure: false,
    };
    let output = run_jsonv2(&host).unwrap();
    assert_eq!(host.next.get(), 3);
    let batch = output.one_batch().unwrap();
    assert_eq!(
        batch.column(0).as_primitive::<Decimal128Type>().value(0),
        10_i128.pow(38) - 1
    );
}

#[test]
fn jsonv2_redacts_tokens_in_errors() {
    let host = SqlApi {
        next: Cell::new(0),
        failure: true,
    };
    let error = run_jsonv2(&host).unwrap_err();
    assert!(error.0.contains("390146"));
    assert!(!error.0.contains(common::TOKEN));
}
