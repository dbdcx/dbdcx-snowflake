//! The table function `query(sql)`: runs a query in Snowflake and returns its result.
//!
//! Planning asks Snowflake for the columns of the query without running it. Execution runs the query and downloads the
//! parts of its result in parallel, as Arrow. docs/snowflake.md has the settings and the secret.

#![forbid(unsafe_code)]

mod api;
mod part;
mod types;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dbdcx::Error;
use dbdcx::arrow_schema::{Schema, SchemaRef};
use dbdcx::functions::{Context, Description, HostContext, Metadata, Morsel, SourceFunction, StepOptions, Unit};

use api::{Connection, QueryResult};
use types::Column;

/// Parts in flight, like the Go driver. Each needs memory for some batches, and hosts limit the heap of the worker to
/// 64 MiB.
const MAX_PARALLELISM: u32 = 10;
/// Rows per output. Snowflake sends small integers in one byte that become decimals of 16 bytes, and an output must not
/// exceed 16 MiB.
const OUTPUT_ROWS: usize = 16 * 1024;

struct Query;

/// The result of a finished query whose parts are being downloaded.
struct Download {
    result: QueryResult,
    schema: SchemaRef,
    next_part: AtomicUsize,
}

fn schema(columns: &[Column]) -> Result<Schema, Error> {
    let fields = columns.iter().map(Column::field).collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

impl SourceFunction for Query {
    type GlobalState = Download;
    type LocalState = ();

    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let sql = metadata.string_argument(0)?;
        let columns = Connection::new(metadata)?.describe(&sql, cx).await?;
        let plan_data = serde_json::to_vec(&columns).map_err(|e| Error::new(e.to_string()))?;
        Ok(Description {
            plan_data: Some(plan_data),
            ..Description::from_schema(&schema(&columns)?)?
        })
    }

    async fn prepare_global_state(metadata: &Metadata, cx: &HostContext) -> Result<Download, Error> {
        let sql = metadata.string_argument(0)?;
        let planned = metadata.plan_data().ok_or("the call was not planned")?;
        let planned: Vec<Column> = serde_json::from_slice(planned).map_err(|e| Error::new(e.to_string()))?;
        let result = Connection::new(metadata)?.query(&sql, cx).await?;
        if result.columns != planned {
            return Err(Error::new("the columns of the query changed since it was planned"));
        }
        Ok(Download {
            schema: Arc::new(schema(&planned)?),
            result,
            next_part: AtomicUsize::new(0),
        })
    }

    fn options(download: &Download) -> StepOptions {
        StepOptions::new("download")
            .max_parallelism(MAX_PARALLELISM)
            .unit(Unit::Rows)
            .estimate(download.result.part_rows.iter().sum())
    }

    /// Downloads one part and emits its rows.
    async fn work(download: &Download, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let result = &download.result;
        let part = download.next_part.fetch_add(1, Ordering::Relaxed);
        let Some(&expected_rows) = result.part_rows.get(part) else {
            return Ok(Morsel::Done);
        };
        if expected_rows == 0 {
            return Ok(Morsel::More);
        }
        let mut reader = result.part(part, cx).await?;
        let mut rows = 0;
        while let Some(batch) = reader.next_batch().await? {
            for offset in (0..batch.num_rows()).step_by(OUTPUT_ROWS) {
                let slice = batch.slice(offset, OUTPUT_ROWS.min(batch.num_rows() - offset));
                let output = types::convert(&slice, &result.columns, &download.schema)?;
                cx.emit_batch(&output).await?;
                cx.progress(output.num_rows() as u64);
                rows += output.num_rows() as u64;
            }
        }
        if rows != expected_rows {
            return Err(Error::new(format!(
                "part {part} has {rows} rows instead of {expected_rows}"
            )));
        }
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    source "query" => Query,
}
