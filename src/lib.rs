//! The snowflake_arrow and snowflake_jsonv2 table functions run SELECT statements in Snowflake.
//!
//! Planning discovers the columns using describeOnly for the connector or a zero-row query for the SQL API.
//! Execution downloads Arrow chunks in parallel or decodes JSONv2 partitions into Arrow batches.
//! See docs/snowflake.md for the arguments and limits of each transport.

#![forbid(unsafe_code)]

mod api;
mod part;
mod sql_api;
mod types;

use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx::arrow_schema::Schema;
use dbdcx::functions::{
    Description, FederationDescription, Function, HostContext, Metadata, MorselGenerator, QualifiedName, RunContext,
    TableWork, Unit, Worker,
};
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

/// Both exports share the federation contract. The selector fixes the protocol for planning and execution.
pub struct Query<const JSONV2: bool>;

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

/// Quote each identifier separately. A dot in a table name is part of that identifier.
fn table_sql(name: &QualifiedName) -> Result<String, Error> {
    if name.database.is_some() && name.schema.is_none() {
        return Err(Error::new("a database-qualified table needs a schema"));
    }
    let parts = [name.database.as_ref(), name.schema.as_ref(), Some(&name.table)];
    let quoted = parts
        .into_iter()
        .flatten()
        .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
        .collect::<Vec<_>>();
    Ok(format!("SELECT * FROM {}", quoted.join(".")))
}

/// The host binds a pushed result by position. Its aliases may differ from Snowflake's.
fn check_result_schema(bytes: &[u8], columns: &[Column]) -> Result<(), Error> {
    let expected = StreamReader::try_new(bytes, None)
        .map_err(|e| Error::new(format!("invalid federation schema: {e}")))?
        .schema();
    let actual = schema(columns)?;
    let types = actual.fields().iter().map(|field| field.data_type());
    if types.ne(expected.fields().iter().map(|field| field.data_type())) {
        return Err(Error::new(format!(
            "unexpected federation schema: {actual}, expected {expected}"
        )));
    }
    Ok(())
}

impl<const JSONV2: bool> Function for Query<JSONV2> {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let name = metadata.federation().map(|request| request.table_name);
        let sql = match &name {
            Some(table) => table_sql(table)?,
            None => metadata.string_argument(0)?,
        };
        let columns = Connection::new(metadata)?.describe::<JSONV2>(&sql, cx).await?;
        Ok(Description {
            federation: Some(FederationDescription {
                dialect: "snowflake".into(),
                qualified_name: name,
                // Session defaults also affect unqualified names in raw SQL.
                target_properties: None,
            }),
            plan_data: Some(to_json(&columns)?),
            progress: Unit::Rows,
            ..Description::from_schema(&schema(&columns)?)?
        })
    }

    async fn run(metadata: &Metadata, scheduler: &mut RunContext) -> Result<(), Error> {
        let sql = metadata.string_argument(0)?;
        let connection = Connection::new(metadata)?;
        // A combined scan has a new SQL statement and result schema, without either source plan.
        let planned: Vec<Column> = match metadata.plan_data() {
            Some(plan) => from_json(plan)?,
            None => {
                let bytes = metadata.result_schema().ok_or("the call was not planned")?;
                let columns = connection.describe::<JSONV2>(&sql, scheduler).await?;
                check_result_schema(bytes, &columns)?;
                columns
            }
        };
        if JSONV2 {
            return connection.run_json(&sql, &planned, scheduler).await;
        }
        let result = connection.query(&sql, scheduler).await?;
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
        let task = TableWork::new(decode)
            .constant_state(to_json(&planned)?)
            .consumes_morsels(download, to_json(&downloads)?)
            .produces_output()
            .max_workers(MAX_WORKERS);
        scheduler.yield_work(task).await?;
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

// The registration section is Wasm-specific. Clippy builds the driver as a native library.
#[cfg(target_arch = "wasm32")]
dbdcx::export! {
    table "snowflake_arrow" => Query<false>,
    table "snowflake_jsonv2" => Query<true>,
}
