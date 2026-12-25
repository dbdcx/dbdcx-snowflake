//! Snowflake SQL API v2. Each statement is independent and returns JSON rows and their Snowflake types.

use std::io::Read;
use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::{DataType, SchemaRef};
use dbdcx::functions::{HostContext, RunContext, TableWork, Worker};
use dbdcx::runtime::http::Request;
use flate2::read::GzDecoder;
use serde::Deserialize;
use serde_json::{json, value::RawValue};
use uuid::Uuid;

use crate::api::Connection;
use crate::types::Column;
use crate::{schema, to_json};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultSet<'a> {
    statement_handle: Option<String>,
    result_set_meta_data: Option<ResultMetadata>,
    #[serde(borrow)]
    data: &'a RawValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultMetadata {
    format: String,
    num_rows: u64,
    row_type: Vec<Column>,
    partition_info: Vec<Partition>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Partition {
    row_count: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Status {
    statement_handle: Option<String>,
    code: Option<String>,
    message: Option<String>,
}

fn parse<'a, T: Deserialize<'a>>(bytes: &'a [u8]) -> Result<T, Error> {
    serde_json::from_slice(bytes).map_err(|e| Error::new(format!("invalid Snowflake SQL API result: {e}")))
}

fn metadata(result: ResultSet<'_>) -> Result<ResultMetadata, Error> {
    let meta = result.result_set_meta_data.ok_or("missing SQL API metadata")?;
    if meta.format != "jsonv2" {
        return Err(Error::new("expected a JSONv2 result"));
    }
    Ok(meta)
}

fn handle(value: Option<&str>) -> Result<Uuid, Error> {
    Uuid::parse_str(value.ok_or("missing statement handle")?).map_err(|_| Error::new("invalid statement handle"))
}

// Stay below the Wasm heap limit even if the server sends a very large compressed partition.
const MAX_PART_BYTES: usize = 8 * 1024 * 1024;

impl Connection {
    fn sql_request(&self, suffix: &str) -> Request {
        let mut request = Request::get(format!("{}/api/v2/statements{suffix}", self.url));
        request.headers = vec![
            ("Accept".into(), "application/json".into()),
            ("User-Agent".into(), crate::api::USER_AGENT.into()),
            ("Authorization".into(), format!("Bearer {}", self.token)),
            (
                "X-Snowflake-Authorization-Token-Type".into(),
                "PROGRAMMATIC_ACCESS_TOKEN".into(),
            ),
        ];
        request
    }

    async fn fetch_json(&self, mut request: Request, cx: &HostContext) -> Result<Vec<u8>, Error> {
        for _ in 0..120 {
            let mut response = cx.http_stream(request).await?;
            let mut bytes = Vec::new();
            while let Some(piece) = response.next().await? {
                if bytes.len() + piece.len() > MAX_PART_BYTES {
                    return Err(Error::new("SQL API partition exceeds 8 MiB, reduce the result size"));
                }
                bytes.extend_from_slice(&piece);
            }
            if bytes.starts_with(&[0x1f, 0x8b]) {
                let mut plain = Vec::new();
                GzDecoder::new(bytes.as_slice())
                    .take(MAX_PART_BYTES as u64 + 1)
                    .read_to_end(&mut plain)
                    .map_err(|_| Error::new("invalid gzip SQL API response"))?;
                if plain.len() > MAX_PART_BYTES {
                    return Err(Error::new("SQL API partition exceeds 8 MiB, reduce the result size"));
                }
                bytes = plain;
            }
            if response.status == 200 {
                return Ok(bytes);
            }
            let status: Status = parse(&bytes)?;
            if response.status != 202 && !(response.status == 429 && status.statement_handle.is_some()) {
                let code = status.code.as_deref().unwrap_or("unknown");
                let message = status.message.unwrap_or_default();
                return Err(Error::new(
                    format!("Snowflake SQL API HTTP {} ({code}): {message}", response.status)
                        .replace(&self.token, "[redacted]"),
                ));
            }
            // Construct the URL on the configured origin. Never forward a PAT to a response-supplied URL.
            request = self.sql_request(&format!("/{}", handle(status.statement_handle.as_deref())?));
        }
        Err(Error::new("Snowflake SQL API polling limit reached"))
    }

    async fn submit(&self, sql: &str, cx: &HostContext) -> Result<Vec<u8>, Error> {
        let mut body = json!({"statement": sql});
        for (parameter, value) in &self.context {
            body[parameter.strip_suffix("Name").unwrap_or(parameter)] = json!(value);
        }
        let mut request = self.sql_request(&format!("?requestId={}", Uuid::new_v4()));
        request.method = "POST".into();
        request.headers.push(("Content-Type".into(), "application/json".into()));
        request.body = to_json(&body)?;
        self.fetch_json(request, cx).await
    }

    pub async fn describe_json(&self, sql: &str, cx: &HostContext) -> Result<Vec<Column>, Error> {
        // The SQL API has no describeOnly. Keep the query in a subquery and request zero rows.
        let query = select(sql)?;
        let bytes = self
            .submit(&format!("SELECT * FROM (\n{query}\n) AS dbdcx_schema LIMIT 0"), cx)
            .await?;
        let meta = metadata(parse(&bytes)?)?;
        if meta.num_rows != 0 {
            return Err(Error::new("Snowflake returned rows during schema discovery"));
        }
        Ok(meta.row_type)
    }

    pub async fn run_json(&self, sql: &str, planned: &[Column], scheduler: &mut RunContext) -> Result<(), Error> {
        let bytes = self.submit(select(sql)?, scheduler).await?;
        let result: ResultSet = parse(&bytes)?;
        let (id, first) = (result.statement_handle.clone(), result.data);
        let meta = metadata(result)?;
        if meta.row_type != planned {
            return Err(Error::new("the columns of the query changed since it was planned"));
        }
        scheduler.estimate(meta.num_rows);
        if meta.partition_info.is_empty() && first.get().trim() != "[]" {
            return Err(Error::new("missing SQL API partition metadata"));
        }
        let mut rows = 0;
        for (index, part) in meta.partition_info.iter().enumerate() {
            let downloaded;
            let data = if index == 0 {
                first
            } else {
                let request = self.sql_request(&format!("/{}?partition={index}", handle(id.as_deref())?));
                downloaded = self.fetch_json(request, scheduler).await?;
                // Subsequent partitions carry just the rows or an envelope without result metadata.
                if downloaded.iter().find(|c| !c.is_ascii_whitespace()) == Some(&b'[') {
                    parse::<&RawValue>(&downloaded)?
                } else {
                    parse::<ResultSet>(&downloaded)?.data
                }
            };
            let task = TableWork::new(decode)
                .constant_state(to_json(&(planned, part.row_count, data))?)
                .produces_output();
            scheduler.yield_work(task).await?;
            rows += part.row_count;
        }
        if rows != meta.num_rows {
            return Err(Error::new("incomplete Snowflake SQL API result"));
        }
        Ok(())
    }
}

fn select(sql: &str) -> Result<&str, Error> {
    let sql = sql.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql);
    let keyword = sql.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or_default();
    if !keyword.eq_ignore_ascii_case("select") && !keyword.eq_ignore_ascii_case("with") {
        return Err(Error::new("the SQL API expects a SELECT or WITH query"));
    }
    Ok(sql)
}

type Row = Vec<Option<String>>;

async fn decode(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let (columns, expected, data): (Vec<Column>, u64, &RawValue) = parse(state)?;
    let schema = Arc::new(schema(&columns)?);
    let text = data
        .get()
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or("expected SQL API rows")?;
    let mut remaining = text.trim_start();
    let mut rows = Vec::new();
    let mut count = 0;
    while !remaining.is_empty() {
        let mut input = serde_json::Deserializer::from_str(remaining).into_iter::<Row>();
        let row = input
            .next()
            .ok_or("missing JSONv2 row")?
            .map_err(|_| Error::new("invalid JSONv2 row"))?;
        if row.len() != columns.len() {
            return Err(Error::new("unexpected JSONv2 column count"));
        }
        rows.push(row);
        remaining = remaining[input.byte_offset()..].trim_start();
        if !remaining.is_empty() {
            remaining = remaining
                .strip_prefix(',')
                .ok_or("expected a row separator")?
                .trim_start();
        }
        count += 1;
        if remaining.is_empty() || rows.len() * columns.len() >= 32768 || rows.len() >= crate::OUTPUT_ROWS {
            let batch = batch(&schema, &rows)?;
            rows.clear();
            worker.emit_rows(&batch).await?;
            worker.progress(batch.num_rows() as u64);
        }
    }
    if count != expected {
        return Err(Error::new(format!(
            "received {count} JSONv2 rows instead of {expected}"
        )));
    }
    Ok(Vec::new())
}

fn batch(schema: &SchemaRef, rows: &[Row]) -> Result<RecordBatch, Error> {
    let arrays = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let values = rows.iter().map(|row| row[index].as_deref());
            array(field.data_type(), values)
                .ok_or_else(|| Error::new(format!("invalid JSONv2 value for {}", field.name())))
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| Error::new(e.to_string()))
}

fn converted<'a, T>(
    values: impl Iterator<Item = Option<&'a str>>,
    parse: impl Fn(&str) -> Option<T>,
) -> Option<Vec<Option<T>>> {
    values
        .map(|v| match v {
            None => Some(None),
            Some(s) => parse(s).map(Some),
        })
        .collect()
}

fn array<'a>(ty: &DataType, values: impl Iterator<Item = Option<&'a str>>) -> Option<ArrayRef> {
    let result: ArrayRef = match ty {
        DataType::Decimal128(precision, scale) => {
            let numbers = converted(values, |v| scaled(v, (*scale).try_into().ok()?))?;
            let decimals = Decimal128Array::from(numbers)
                .with_precision_and_scale(*precision, *scale)
                .ok()?;
            decimals.validate_decimal_precision(*precision).ok()?;
            Arc::new(decimals)
        }
        DataType::Utf8 => Arc::new(StringArray::from_iter(values)),
        DataType::Boolean => Arc::new(BooleanArray::from(converted(values, |v| v.parse::<bool>().ok())?)),
        DataType::Float64 => Arc::new(Float64Array::from(converted(values, |v| v.parse::<f64>().ok())?)),
        DataType::Date32 => Arc::new(Date32Array::from(converted(values, |v| v.parse::<i32>().ok())?)),
        DataType::Binary => {
            let bytes = converted(values, |v| {
                if v.len() % 2 != 0 || !v.is_ascii() {
                    return None;
                }
                (0..v.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&v[i..i + 2], 16).ok())
                    .collect::<Option<Vec<_>>>()
            })?;
            Arc::new(BinaryArray::from_iter(bytes.iter().map(|v| v.as_deref())))
        }
        DataType::Time64(_) => Arc::new(Time64MicrosecondArray::from(converted(values, micros)?)),
        DataType::Timestamp(_, zone) => {
            let times = converted(values, |v| micros(v.split_once(' ').map_or(v, |(seconds, _)| seconds)))?;
            Arc::new(TimestampMicrosecondArray::from(times).with_timezone_opt(zone.clone()))
        }
        _ => return None,
    };
    Some(result)
}

fn micros(value: &str) -> Option<i64> {
    scaled(value, 9)?.div_euclid(1000).try_into().ok()
}

// Preserve all 38 digits. In particular -0.5 must retain its sign.
fn scaled(value: &str, scale: usize) -> Option<i128> {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let digits = whole.strip_prefix('-').unwrap_or(whole);
    if digits.is_empty()
        || !digits.bytes().chain(fraction.bytes()).all(|b| b.is_ascii_digit())
        || fraction.len() > scale
    {
        return None;
    }
    let mut number = whole.parse::<i128>().ok()?;
    for digit in fraction
        .bytes()
        .map(|b| b - b'0')
        .chain(std::iter::repeat(0))
        .take(scale)
    {
        let digit = i128::from(digit);
        number = number
            .checked_mul(10)?
            .checked_add(if whole.starts_with('-') { -digit } else { digit })?;
    }
    Some(number)
}
