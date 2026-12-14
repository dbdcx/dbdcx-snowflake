//! The types of Snowflake as types of the functions contract, and the Arrow arrays of Snowflake as arrays of those types.
//!
//! Snowflake encodes some types in its own way, like the results of its drivers (e.g. `arrowbatches/converter.go` in
//! https://github.com/snowflakedb/gosnowflake): decimals, times and timestamps are integers in units of 10^-scale, in
//! the smallest integer type that fits a batch; timestamps can also be structs of seconds and nanoseconds.

use std::collections::HashMap;
use std::sync::Arc;

use dbdcx::Error;
use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::{ArrowPrimitiveType, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type};
use dbdcx::arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use dbdcx::arrow_schema::{DataType, Field, SchemaRef, TimeUnit};
use dbdcx::serde::{Deserialize, Serialize};

const NANOSECONDS: i128 = 1_000_000_000;

/// A column of a result, as Snowflake describes it. Without its length and nullability, which do not change the output
/// type.
#[derive(serde::Deserialize)]
pub struct RowType {
    name: String,
    #[serde(rename = "type")]
    snowflake_type: String,
    precision: Option<u8>,
    scale: Option<i8>,
}

/// The same for the plan and for tasks, which get it with the serde of the SDK.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(crate = "dbdcx::serde")]
pub struct Column {
    name: String,
    snowflake_type: String,
    precision: Option<u8>,
    scale: Option<i8>,
}

impl From<RowType> for Column {
    fn from(column: RowType) -> Self {
        Self {
            name: column.name,
            // The documentation has the types in upper case, examples of responses in lower case
            snowflake_type: column.snowflake_type.to_uppercase(),
            precision: column.precision,
            scale: column.scale,
        }
    }
}

impl Column {
    /// The output column.
    pub fn field(&self) -> Result<Field, Error> {
        let data_type = match self.snowflake_type.as_str() {
            "FIXED" => DataType::Decimal128(self.precision.unwrap_or(38), self.scale.unwrap_or(0)),
            "REAL" | "FLOAT" => DataType::Float64,
            "BOOLEAN" => DataType::Boolean,
            "TEXT" => DataType::Utf8,
            "BINARY" => DataType::Binary,
            "DATE" => DataType::Date32,
            "TIME" => DataType::Time64(TimeUnit::Microsecond),
            "TIMESTAMP_NTZ" => DataType::Timestamp(TimeUnit::Microsecond, None),
            // The instant; the offset that TIMESTAMP_TZ also stores has no counterpart
            "TIMESTAMP_LTZ" | "TIMESTAMP_TZ" => DataType::Timestamp(TimeUnit::Microsecond, Some("Utc".into())),
            "VARIANT" | "OBJECT" | "ARRAY" => {
                let json = HashMap::from([("dbdcx:type".to_owned(), "JSON".to_owned())]);
                return Ok(Field::new(&self.name, DataType::Utf8, true).with_metadata(json));
            }
            other => {
                return Err(Error::new(format!(
                    "column {} has the unsupported type {other}, cast it in the query",
                    self.name
                )));
            }
        };
        Ok(Field::new(&self.name, data_type, true))
    }

    /// The array as an array of the output type.
    fn convert(&self, array: &ArrayRef, output: &DataType) -> Result<ArrayRef, Error> {
        if array.data_type() == output {
            return Ok(array.clone());
        }
        let converted = match output {
            DataType::Decimal128(precision, scale) => self.integers(array).and_then(|values| {
                let decimals = Decimal128Array::from(values).with_precision_and_scale(*precision, *scale);
                Some(Arc::new(decimals.ok()?) as ArrayRef)
            }),
            DataType::Time64(TimeUnit::Microsecond) => self
                .scaled_nanoseconds(array)
                .and_then(microseconds)
                .map(|values| Arc::new(Time64MicrosecondArray::from(values)) as ArrayRef),
            DataType::Timestamp(TimeUnit::Microsecond, timezone) => self
                .timestamp_nanoseconds(array)
                .and_then(microseconds)
                .map(|values| TimestampMicrosecondArray::from(values).with_timezone_opt(timezone.clone()))
                .map(|values| Arc::new(values) as ArrayRef),
            _ => None,
        };
        converted.ok_or_else(|| {
            Error::new(format!(
                "cannot read column {} of type {} from the Arrow type {}",
                self.name,
                self.snowflake_type,
                array.data_type()
            ))
        })
    }

    /// The values of an integer array, or of a decimal array with the scale of the column.
    fn integers(&self, array: &ArrayRef) -> Option<Vec<Option<i128>>> {
        fn widen<T: ArrowPrimitiveType<Native: Into<i128>>>(array: &ArrayRef) -> Option<Vec<Option<i128>>> {
            let values = array.as_primitive_opt::<T>()?;
            Some(values.iter().map(|value| value.map(Into::into)).collect())
        }
        match array.data_type() {
            DataType::Int8 => widen::<Int8Type>(array),
            DataType::Int16 => widen::<Int16Type>(array),
            DataType::Int32 => widen::<Int32Type>(array),
            DataType::Int64 => widen::<Int64Type>(array),
            DataType::Decimal128(_, scale) if *scale == self.scale.unwrap_or(0) => widen::<Decimal128Type>(array),
            _ => None,
        }
    }

    /// Integers in units of 10^-scale seconds as nanoseconds.
    fn scaled_nanoseconds(&self, array: &ArrayRef) -> Option<Vec<Option<i128>>> {
        let digits = 9u32.checked_sub(self.scale.unwrap_or(9).try_into().ok()?)?;
        let values = self.integers(array)?;
        Some(values.into_iter().map(|v| Some(v? * 10i128.pow(digits))).collect())
    }

    /// The nanoseconds since the epoch of a timestamp array: scaled integers, or a struct of
    /// - seconds and nanoseconds,
    /// - seconds, nanoseconds and time zone (`TIMESTAMP_TZ`), or
    /// - scaled integers and time zone (`TIMESTAMP_TZ`).
    fn timestamp_nanoseconds(&self, array: &ArrayRef) -> Option<Vec<Option<i128>>> {
        let Some(parts) = array.as_struct_opt() else {
            return self.scaled_nanoseconds(array);
        };
        let values = match (parts.num_columns(), self.snowflake_type.as_str()) {
            (2, "TIMESTAMP_TZ") => self.scaled_nanoseconds(parts.column(0))?,
            (2, _) | (3, "TIMESTAMP_TZ") => {
                let (seconds, fractions) = (self.integers(parts.column(0))?, self.integers(parts.column(1))?);
                let parts = seconds.into_iter().zip(fractions);
                parts.map(|(s, f)| Some(s? * NANOSECONDS + f?)).collect()
            }
            _ => return None,
        };
        // A NULL is marked in the struct, its parts can have any value
        let values = values.into_iter().enumerate();
        Some(values.map(|(row, v)| v.filter(|_| parts.is_valid(row))).collect())
    }
}

/// Rounds nanoseconds down to microseconds, the precision of the contract. None if a value is out of range.
fn microseconds(nanoseconds: Vec<Option<i128>>) -> Option<Vec<Option<i64>>> {
    let microseconds = |value: i128| i64::try_from(value.div_euclid(1000)).ok();
    nanoseconds
        .into_iter()
        .map(|value| match value {
            Some(value) => microseconds(value).map(Some),
            None => Some(None),
        })
        .collect()
}

/// A batch of Snowflake as a batch of the output schema.
pub fn convert(batch: &RecordBatch, columns: &[Column], schema: &SchemaRef) -> Result<RecordBatch, Error> {
    if batch.num_columns() != columns.len() {
        return Err(Error::new(format!(
            "Snowflake sent {} columns instead of {}",
            batch.num_columns(),
            columns.len()
        )));
    }
    let arrays = columns
        .iter()
        .zip(batch.columns())
        .zip(schema.fields())
        .map(|((column, array), field)| column.convert(array, field.data_type()))
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| Error::new(format!("invalid batch: {e}")))
}
