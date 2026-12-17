//! The table function `query(sql, account_url, user, token)`: runs a query in Snowflake and returns its result.
//!
//! Planning asks Snowflake for the columns of the query without running it. Execution runs the query, and its task
//! downloads the parts of the result as Arrow: a morsel generator starts the downloads and hands each over when its
//! response begins, and workers decode the parts while they arrive. docs/snowflake.md has the arguments.

#![forbid(unsafe_code)]

mod api;
mod part;
mod types;

use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::Schema;
use dbdcx::functions::{Description, Function, HostContext, Metadata, MorselGenerator, Scheduler, Task, Unit, Worker};
use dbdcx::runtime::logging::{self, Level};
use futures::stream::{self, StreamExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;

use api::{Begun, ChunkHeaders, Connection, Part};
use types::Column;

/// Parts in flight, like the Go driver. The host keeps what arrives until a worker reads it.
const MAX_DOWNLOADS: usize = 10;
/// Parts that are decoded at the same time. Each needs memory for some batches, and hosts limit the heap of the runtime
/// to 64 MiB.
const MAX_WORKERS: u32 = 10;
/// Rows per output. Snowflake sends small integers in one byte that become decimals of 16 bytes, and an output must not
/// exceed 16 MiB.
const OUTPUT_ROWS: usize = 16 * 1024;

/// The function. Its task downloads the parts of the result.
struct Query;

/// What the morsel generator needs: the parts and the headers of their URLs.
type Downloads = (Vec<Part>, ChunkHeaders);

/// A morsel: a part, whose download began, and its rows.
type Download = (u32, Begun, u64);

/// The plan data, the states of the task and its morsels are JSON.
fn to_json(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|e| Error::new(e.to_string()))
}

fn from_json<T: DeserializeOwned>(json: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(json).map_err(|e| Error::new(e.to_string()))
}

/// Adds an event to the log of the host, for those who run it.
fn log(level: Level, topic: &str, json: serde_json::Value) {
    logging::log(level, topic, &json.to_string());
}

fn schema(columns: &[Column]) -> Result<Schema, Error> {
    let fields = columns.iter().map(Column::field).collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

impl Function for Query {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let sql = metadata.string_argument(0)?;
        let columns = Connection::new(metadata)?.describe(&sql, cx).await?;
        Ok(Description {
            plan_data: Some(to_json(&columns)?),
            progress: Unit::Rows,
            ..Description::from_schema(&schema(&columns)?)?
        })
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let sql = metadata.string_argument(0)?;
        let planned: Vec<Column> = from_json(metadata.plan_data().ok_or("the call was not planned")?)?;
        let result = Connection::new(metadata)?.query(&sql, scheduler).await?;
        if result.columns != planned {
            return Err(Error::new("the columns of the query changed since it was planned"));
        }
        let rows = result.part_rows.iter().sum();
        log(
            Level::Info,
            "query-done",
            json!({"parts": result.part_rows.len(), "rows": rows}),
        );
        scheduler.estimate(rows);
        let downloads: Downloads = result.into_parts();
        let task = Task::new(decode)
            .constant_state(to_json(&planned)?)
            .consumes_morsels(download, to_json(&downloads)?)
            .produces_output()
            .max_workers(MAX_WORKERS);
        scheduler.schedule_task(task).await?;
        Ok(())
    }
}

/// The morsel generator: starts the downloads of the parts, `MAX_DOWNLOADS` at a time, and hands each over when its
/// response begins, while the others go on. Its state is the `Downloads`, a morsel a `Download`.
async fn download(state: &Buffer, generator: &mut MorselGenerator) -> Result<(), Error> {
    let (parts, headers): Downloads = from_json(state)?;
    let (headers, host) = (&headers, generator.host());
    let begin = |(part, source, rows): Part| async move {
        Ok::<_, Error>((part, source.begin(part, headers, &host).await?, rows))
    };
    let mut downloads = stream::iter(parts).map(begin).buffer_unordered(MAX_DOWNLOADS);
    while let Some(download) = downloads.next().await {
        generator.yield_morsel(to_json(&download?)?).await;
    }
    Ok(())
}

/// Decodes parts while they arrive and emits their rows. The state is the columns, a morsel a `Download`.
async fn decode(columns: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let columns: Vec<Column> = from_json(columns)?;
    let schema = Arc::new(schema(&columns)?);
    while let Some(download) = worker.next_morsel().await? {
        let (part, begun, expected_rows): Download = from_json(&download)?;
        let mut reader = begun.open(worker).await?;
        let mut rows = 0;
        while let Some(batch) = reader.next_batch().await? {
            for offset in (0..batch.num_rows()).step_by(OUTPUT_ROWS) {
                let slice = batch.slice(offset, OUTPUT_ROWS.min(batch.num_rows() - offset));
                let output = types::convert(&slice, &columns, &schema)?;
                worker.emit_rows(&output).await?;
                worker.progress(output.num_rows() as u64);
                rows += output.num_rows() as u64;
            }
        }
        if rows != expected_rows {
            return Err(Error::new(format!(
                "part {part} has {rows} rows instead of {expected_rows}"
            )));
        }
        log(Level::Trace, "part-decoded", json!({"part": part, "rows": rows}));
    }
    Ok(Vec::new())
}

dbdcx::export! {
    table "query" => Query,
}
