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
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, LocalStepSetup, Metadata, Morsel, StepOptions, Unit,
    WorkStep,
};

use api::{Connection, QueryResult};
use types::Column;

/// Parts in flight, like the Go driver. Each needs memory for some batches, and hosts limit the heap of the runtime to
/// 64 MiB.
const MAX_DOWNLOADS: u32 = 10;
/// Rows per output. Snowflake sends small integers in one byte that become decimals of 16 bytes, and an output must not
/// exceed 16 MiB.
const OUTPUT_ROWS: usize = 16 * 1024;

/// A finished query whose parts are being downloaded.
struct Query {
    result: QueryResult,
    schema: SchemaRef,
    next_part: AtomicUsize,
}

fn schema(columns: &[Column]) -> Result<Schema, Error> {
    let fields = columns.iter().map(Column::field).collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

impl Function for Query {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let sql = metadata.string_argument(0)?;
        let columns = Connection::new(metadata)?.describe(&sql, cx).await?;
        let plan_data = serde_json::to_vec(&columns).map_err(|e| Error::new(e.to_string()))?;
        Ok(Description {
            plan_data: Some(plan_data),
            ..Description::from_schema(&schema(&columns)?)?
        })
    }

    async fn prepare_operator(metadata: &Metadata, cx: &HostContext) -> Result<Self, Error> {
        let sql = metadata.string_argument(0)?;
        let planned = metadata.plan_data().ok_or("the call was not planned")?;
        let planned: Vec<Column> = serde_json::from_slice(planned).map_err(|e| Error::new(e.to_string()))?;
        let result = Connection::new(metadata)?.query(&sql, cx).await?;
        if result.columns != planned {
            return Err(Error::new("the columns of the query changed since it was planned"));
        }
        Ok(Self {
            schema: Arc::new(schema(&planned)?),
            result,
            next_part: AtomicUsize::new(0),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for Query {
    /// Whether the local works: the host chooses how many locals there are, and those beyond the limit have nothing to do
    type LocalState = bool;

    fn options(&self) -> StepOptions {
        StepOptions::new("download")
            .unit(Unit::Rows)
            .estimate(self.result.part_rows.iter().sum())
    }

    async fn prepare_local_state(&self, setup: &LocalStepSetup, _: &HostContext) -> Result<bool, Error> {
        Ok(setup.index < MAX_DOWNLOADS)
    }

    /// Downloads one part and emits its rows.
    async fn work(&self, works: &mut bool, cx: &mut Context) -> Result<Morsel, Error> {
        if !*works {
            return Ok(Morsel::Done);
        }
        let result = &self.result;
        let part = self.next_part.fetch_add(1, Ordering::Relaxed);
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
                let output = types::convert(&slice, &result.columns, &self.schema)?;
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
    table "query" => Query,
}
