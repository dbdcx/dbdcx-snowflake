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
use dbdcx::arrow_schema::Schema;
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata, Shared, Unit};
use futures::stream::{self, TryStreamExt};

use api::{ChunkHeaders, Connection, Part};
use types::Column;

/// Parts in flight, like the Go driver. Each needs memory for some batches, and hosts limit the heap of the runtime to
/// 64 MiB.
const MAX_DOWNLOADS: usize = 10;
/// Rows per output. Snowflake sends small integers in one byte that become decimals of 16 bytes, and an output must not
/// exceed 16 MiB.
const OUTPUT_ROWS: usize = 16 * 1024;

/// The function. Its parts are downloaded by tasks.
struct Query;

/// What every download needs: the columns and the headers.
type Downloads = (Vec<Column>, ChunkHeaders);

fn schema(columns: &[Column]) -> Result<Schema, Error> {
    let fields = columns.iter().map(Column::field).collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

impl Function for Query {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let sql = metadata.string_argument(0)?;
        let columns = Connection::new(metadata)?.describe(&sql, cx).await?;
        let description = Description {
            progress: Unit::Rows,
            ..Description::from_schema(&schema(&columns)?)?
        };
        description.with_plan(&columns)
    }

    async fn run(metadata: &Metadata, cx: &mut Context) -> Result<(), Error> {
        let sql = metadata.string_argument(0)?;
        let planned: Vec<Column> = metadata.plan()?;
        let result = Connection::new(metadata)?.query(&sql, cx).await?;
        if result.columns != planned {
            return Err(Error::new("the columns of the query changed since it was planned"));
        }
        cx.estimate(result.part_rows.iter().sum());
        let (parts, headers) = result.into_parts();
        let downloads = cx.share(&(planned, headers))?;
        let cx = &*cx;
        // The next download begins when one is done
        stream::iter(parts.into_iter().map(Ok))
            .try_for_each_concurrent(MAX_DOWNLOADS, |part| async move {
                cx.spawn(download, (downloads, part))?.await
            })
            .await
    }
}

/// Downloads one part and emits its rows.
async fn download((downloads, part): (Shared<Downloads>, Part), cx: &mut Context) -> Result<(), Error> {
    let downloads = cx.load(downloads).await?;
    let (columns, headers) = &*downloads;
    let (part, source, expected_rows) = part;
    let schema = Arc::new(schema(columns)?);
    let mut reader = source.open(part, headers, cx).await?;
    let mut rows = 0;
    while let Some(batch) = reader.next_batch().await? {
        for offset in (0..batch.num_rows()).step_by(OUTPUT_ROWS) {
            let slice = batch.slice(offset, OUTPUT_ROWS.min(batch.num_rows() - offset));
            let output = types::convert(&slice, columns, &schema)?;
            cx.emit_batch(&output).await?;
            cx.progress(output.num_rows() as u64);
            rows += output.num_rows() as u64;
        }
    }
    match rows == expected_rows {
        true => Ok(()),
        false => Err(Error::new(format!(
            "part {part} has {rows} rows instead of {expected_rows}"
        ))),
    }
}

dbdcx::export! {
    table "query" => Query,
}
