//! Queries with the same result in fakesnow (tests/fakesnow.rs) and in a Snowflake account (tests/live.rs).

use dbdcx::arrow_array::Array;
use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::{
    Date32Type, Decimal128Type, Float64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use dbdcx_test_core::Result;
use dbdcx_test_core::coroutine::Run;

use crate::common::outputs;

/// Values of every supported type that fakesnow has, as literals.
pub fn types_survive(run: &dyn Fn(&str) -> Result<Run>) {
    let columns = [
        ("N", "-1234.56::NUMBER(10, 2)"),
        ("F", "0.5::FLOAT"),
        ("B", "TRUE"),
        ("S", "'Zoë'::VARCHAR"),
        ("BIN", "TO_BINARY('00FF', 'HEX')"),
        ("D", "'2020-01-01'::DATE"),
        ("T", "'01:02:03.5'::TIME"),
        ("NTZ", "'1969-12-31 23:59:59.25'::TIMESTAMP_NTZ"),
        ("TZ", "'2020-01-01 00:00:00.5 +00:00'::TIMESTAMP_TZ"),
        ("V", "PARSE_JSON('{\"a\": 1}')"),
    ];
    let select: Vec<_> = columns
        .iter()
        .map(|(name, value)| format!("{value} AS {name}"))
        .collect();
    let run = run(&format!("SELECT {}", select.join(", "))).unwrap();
    let outputs = outputs(&run);
    let column = |name: &str| outputs[0].column_by_name(name).unwrap().clone();
    assert!(columns.iter().all(|(name, _)| column(name).is_valid(0)));
    assert_eq!(column("N").as_primitive::<Decimal128Type>().value(0), -123_456);
    assert_eq!(column("F").as_primitive::<Float64Type>().value(0), 0.5);
    assert!(column("B").as_boolean().value(0));
    assert_eq!(column("S").as_string::<i32>().value(0), "Zoë");
    assert_eq!(column("BIN").as_binary::<i32>().value(0), b"\x00\xff");
    assert_eq!(column("D").as_primitive::<Date32Type>().value(0), 18262);
    assert_eq!(
        column("T").as_primitive::<Time64MicrosecondType>().value(0),
        3_723_500_000
    );
    let timestamp = |name: &str| column(name).as_primitive::<TimestampMicrosecondType>().value(0);
    assert_eq!(timestamp("NTZ"), -750_000);
    assert_eq!(timestamp("TZ"), 1_577_836_800_500_000);
    let json: String = column("V").as_string::<i32>().value(0).split_whitespace().collect();
    assert_eq!(json, "{\"a\":1}");
}

pub fn a_query_without_rows_has_no_output(run: &dyn Fn(&str) -> Result<Run>) {
    let run = run("SELECT 1 AS N WHERE FALSE").unwrap();
    assert_eq!(run.description.columns, ["N"]);
    assert!(run.outputs.is_empty());
}
