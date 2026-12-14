//! The table function `query(sql)`: runs a query in Snowflake and returns its result.
//!
//! Planning asks Snowflake for the columns of the query without running it. Execution runs the query and downloads the
//! parts of its result in parallel, as Arrow. docs/snowflake.md has the settings and the secret.

#![forbid(unsafe_code)]

mod api;
mod part;
mod types;

use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_schema::Schema;
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task, Unit, Worker};
use serde::Serialize;
use serde::de::DeserializeOwned;

use api::{ChunkHeaders, Connection, Part};
use types::Column;

/// Parts in flight, like the Go driver. Each needs memory for some batches, and hosts limit the heap of the runtime to
/// 64 MiB.
const MAX_DOWNLOADS: u32 = 10;
/// Rows per output. Snowflake sends small integers in one byte that become decimals of 16 bytes, and an output must not
/// exceed 16 MiB.
const OUTPUT_ROWS: usize = 16 * 1024;

/// The function. Its task downloads the parts of the result.
struct Query;

/// What every worker needs: the columns and the headers.
type Downloads = (Vec<Column>, ChunkHeaders);

/// The plan data, the state of the task and its morsels are JSON.
fn to_json(value: &impl Serialize) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|e| Error::new(e.to_string()))
}

fn from_json<T: DeserializeOwned>(json: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(json).map_err(|e| Error::new(e.to_string()))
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
        scheduler.estimate(result.part_rows.iter().sum());
        let (parts, headers) = result.into_parts();
        let downloads: Downloads = (planned, headers);
        let parts = parts.iter().map(to_json).collect::<Result<Vec<_>, _>>()?;
        let mut task = Task::new(download)
            .state(to_json(&downloads)?)
            .morsels(parts)
            .max_workers(MAX_DOWNLOADS);
        scheduler.schedule_task(&mut task).await
    }
}

/// Downloads parts and emits their rows. The state is the `Downloads`, a morsel a `Part`.
async fn download(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let (columns, headers): Downloads = from_json(state)?;
    let schema = Arc::new(schema(&columns)?);
    while let Some(part) = worker.take_morsel().await? {
        let (part, source, expected_rows): Part = from_json(&part)?;
        let mut reader = source.open(part, &headers, worker).await?;
        let mut rows = 0;
        while let Some(batch) = reader.next_batch().await? {
            for offset in (0..batch.num_rows()).step_by(OUTPUT_ROWS) {
                let slice = batch.slice(offset, OUTPUT_ROWS.min(batch.num_rows() - offset));
                let output = types::convert(&slice, &columns, &schema)?;
                worker.consume_output_batch(&output).await?;
                worker.progress(output.num_rows() as u64);
                rows += output.num_rows() as u64;
            }
        }
        if rows != expected_rows {
            return Err(Error::new(format!(
                "part {part} has {rows} rows instead of {expected_rows}"
            )));
        }
    }
    Ok(Vec::new())
}

dbdcx::export! {
    table "query" => Query,
}
