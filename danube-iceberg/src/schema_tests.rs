//! Unit tests for `schema.rs` — RecordBatch construction from Danube messages.
//!
//! These tests validate the two payload decode paths (JSON and Avro) and
//! verify that metadata columns + payload columns merge correctly into a
//! final `RecordBatch`.

use super::*;
use arrow_array::cast::AsArray;
use arrow_array::Array;
use bytes::Bytes;
use danube_core::message::{MessageID, StreamMessage};
use std::collections::HashMap;

/// Helper to create a `DecodedMessage` with the given offset and payload bytes.
///
/// Fills in reasonable defaults for all metadata fields so tests only need
/// to specify what varies (offset + payload).
fn test_decoded_message(offset: u64, payload: &[u8]) -> crate::segment_reader::DecodedMessage {
    crate::segment_reader::DecodedMessage {
        offset,
        message: StreamMessage {
            request_id: offset,
            msg_id: MessageID {
                producer_id: 1,
                topic_name: "test/topic".to_string(),
                broker_addr: "localhost:6650".to_string(),
                topic_offset: offset,
            },
            payload: Bytes::copy_from_slice(payload),
            publish_time: 1720000000 + offset,
            producer_name: format!("producer-{}", offset),
            subscription_name: None,
            attributes: HashMap::new(),
            schema_id: Some(1),
            schema_version: Some(1),
            routing_key: Some(format!("key-{}", offset)),
            delivery_count: 0,
        },
    }
}

/// Verifies the JSON payload → RecordBatch round-trip.
///
/// Two JSON messages with `temperature` (f64) and `sensor_id` (string) fields
/// are converted via `messages_to_registry_batch` with `PayloadFormat::Json`.
/// The test asserts that:
/// - Metadata columns (offset, publish_time, producer_name, routing_key) are
///   populated correctly.
/// - Payload columns are parsed into the expected Arrow types and values.
///
/// This is a regression test — it must continue working after adding the
/// Avro decode branch.
#[test]
fn json_payload_roundtrip() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("offset", DataType::Int64, false),
        Field::new("publish_time", DataType::Int64, false),
        Field::new("producer_name", DataType::Utf8, false),
        Field::new("routing_key", DataType::Utf8, true),
        Field::new("temperature", DataType::Float64, true),
        Field::new("sensor_id", DataType::Utf8, true),
    ]));

    let msg1 = test_decoded_message(0, br#"{"temperature": 23.5, "sensor_id": "s1"}"#);
    let msg2 = test_decoded_message(1, br#"{"temperature": 19.8, "sensor_id": "s2"}"#);

    let batch = messages_to_registry_batch(
        &[msg1, msg2],
        &schema,
        &PayloadFormat::Json,
        1, // schema_id (unused for JSON)
    )
    .unwrap();

    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 6);

    // Verify metadata columns
    let offsets = batch
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(offsets.value(0), 0);
    assert_eq!(offsets.value(1), 1);

    // Verify payload columns
    let temps = batch
        .column(4)
        .as_primitive::<arrow_array::types::Float64Type>();
    assert!((temps.value(0) - 23.5).abs() < 1e-10);
    assert!((temps.value(1) - 19.8).abs() < 1e-10);

    let sensors = batch.column(5).as_string::<i32>();
    assert_eq!(sensors.value(0), "s1");
    assert_eq!(sensors.value(1), "s2");
}

/// Verifies the complete Avro payload → RecordBatch round-trip.
///
/// Two Avro-encoded records (sensor_id: string, temperature: double,
/// count: long, active: boolean) are serialized with `apache_avro::to_avro_datum`
/// and then decoded via `messages_to_registry_batch` with `PayloadFormat::Avro`.
///
/// The test:
/// 1. Calls `decode_avro_payloads` first to discover the Arrow types that
///    `arrow-avro` infers from the Avro schema (so the full schema is built
///    correctly — metadata + payload columns).
/// 2. Calls `messages_to_registry_batch` with the full schema.
/// 3. Asserts metadata + payload column values.
///
/// This validates the fix for Bug 1 — Avro binary payloads were previously
/// silently producing null columns because `serde_json::from_slice` can't
/// parse binary data. Now `arrow-avro` decodes them directly to Arrow.
#[test]
fn avro_payload_roundtrip() {
    let avro_schema_str = r#"{
        "type": "record",
        "name": "SensorReading",
        "fields": [
            {"name": "sensor_id", "type": "string"},
            {"name": "temperature", "type": "double"},
            {"name": "count", "type": "long"},
            {"name": "active", "type": "boolean"}
        ]
    }"#;
    let avro_schema = apache_avro::Schema::parse_str(avro_schema_str).unwrap();

    // Encode two messages as Avro binary
    let record1 = apache_avro::types::Value::Record(vec![
        (
            "sensor_id".into(),
            apache_avro::types::Value::String("sensor-A".into()),
        ),
        (
            "temperature".into(),
            apache_avro::types::Value::Double(22.5),
        ),
        ("count".into(), apache_avro::types::Value::Long(42)),
        ("active".into(), apache_avro::types::Value::Boolean(true)),
    ]);
    let record2 = apache_avro::types::Value::Record(vec![
        (
            "sensor_id".into(),
            apache_avro::types::Value::String("sensor-B".into()),
        ),
        (
            "temperature".into(),
            apache_avro::types::Value::Double(-3.1),
        ),
        ("count".into(), apache_avro::types::Value::Long(0)),
        ("active".into(), apache_avro::types::Value::Boolean(false)),
    ]);

    let payload1 = apache_avro::to_avro_datum(&avro_schema, record1).unwrap();
    let payload2 = apache_avro::to_avro_datum(&avro_schema, record2).unwrap();

    // Decode payload columns to discover arrow-avro's inferred schema
    let payload_batch = decode_avro_payloads(
        &[
            test_decoded_message(0, &payload1),
            test_decoded_message(1, &payload2),
        ],
        avro_schema_str,
        1,
    )
    .unwrap();

    // Build the full Arrow schema from arrow-avro's output (metadata + payload)
    let mut fields = vec![
        Arc::new(Field::new("offset", DataType::Int64, false)),
        Arc::new(Field::new("publish_time", DataType::Int64, false)),
        Arc::new(Field::new("producer_name", DataType::Utf8, false)),
        Arc::new(Field::new("routing_key", DataType::Utf8, true)),
    ];
    for f in payload_batch.schema().fields() {
        fields.push(f.clone());
    }
    let full_schema = Arc::new(Schema::new(fields));

    let msg1 = test_decoded_message(0, &payload1);
    let msg2 = test_decoded_message(1, &payload2);

    let batch = messages_to_registry_batch(
        &[msg1, msg2],
        &full_schema,
        &PayloadFormat::Avro {
            schema_json: avro_schema_str.to_string(),
        },
        1,
    )
    .unwrap();

    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 8);

    // Verify metadata columns
    let offsets = batch
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(offsets.value(0), 0);
    assert_eq!(offsets.value(1), 1);

    // Verify payload columns — find them by name (arrow-avro determines the order)
    let schema_ref = batch.schema();

    let sensor_col = schema_ref.index_of("sensor_id").unwrap();
    let sensor_ids = batch.column(sensor_col).as_string::<i32>();
    assert_eq!(sensor_ids.value(0), "sensor-A");
    assert_eq!(sensor_ids.value(1), "sensor-B");

    let temp_col = schema_ref.index_of("temperature").unwrap();
    let temps = batch
        .column(temp_col)
        .as_primitive::<arrow_array::types::Float64Type>();
    assert!((temps.value(0) - 22.5).abs() < 1e-10);
    assert!((temps.value(1) - (-3.1)).abs() < 1e-10);

    let count_col = schema_ref.index_of("count").unwrap();
    let counts = batch
        .column(count_col)
        .as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(counts.value(0), 42);
    assert_eq!(counts.value(1), 0);

    let active_col = schema_ref.index_of("active").unwrap();
    let actives = batch.column(active_col).as_boolean();
    assert!(actives.value(0));
    assert!(!actives.value(1));
}

/// A corrupt Avro payload becomes a row of nulls: rows never drop or shift.
#[test]
fn avro_payload_corrupt_becomes_null_row() {
    let avro_schema_str = r#"{
        "type": "record",
        "name": "Simple",
        "fields": [
            {"name": "name", "type": "string"}
        ]
    }"#;
    let schema = apache_avro::Schema::parse_str(avro_schema_str).unwrap();
    let encode = |name: &str| {
        let record = apache_avro::types::Value::Record(vec![("name".into(), name.into())]);
        apache_avro::to_avro_datum(&schema, record).unwrap()
    };
    let mut trailing = encode("c");
    trailing.push(0x00);

    let batch = decode_avro_payloads(
        &[
            test_decoded_message(0, &encode("a")),
            test_decoded_message(1, b"\xff\xff\xff not avro"),
            test_decoded_message(2, &encode("b")),
            test_decoded_message(3, &trailing),
        ],
        avro_schema_str,
        1,
    )
    .unwrap();

    assert_eq!(batch.num_rows(), 4);
    let names = batch.column(0).as_string::<i32>();
    assert_eq!(names.value(0), "a");
    assert!(names.is_null(1));
    assert_eq!(names.value(2), "b");
    assert!(names.is_null(3), "trailing bytes count as corrupt");
}

/// Every payload corrupt: still one (null) row per message.
#[test]
fn avro_payload_all_corrupt_keeps_rows() {
    let avro_schema_str =
        r#"{"type":"record","name":"Simple","fields":[{"name":"name","type":"string"}]}"#;
    let batch = decode_avro_payloads(
        &[
            test_decoded_message(0, b"\xff"),
            test_decoded_message(1, b"\xff"),
        ],
        avro_schema_str,
        1,
    )
    .unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert!(batch.column(0).is_null(0));
}

/// `number` and `string` subjects export one typed `value` column.
#[test]
fn primitive_payloads_become_value_columns() {
    let number_schema = Arc::new(Schema::new(vec![
        Field::new("offset", DataType::Int64, false),
        Field::new("publish_time", DataType::Int64, false),
        Field::new("producer_name", DataType::Utf8, false),
        Field::new("routing_key", DataType::Utf8, true),
        Field::new("value", DataType::Float64, true),
    ]));
    let batch = messages_to_registry_batch(
        &[
            test_decoded_message(0, b"21.5"),
            test_decoded_message(1, b"warm"),
            test_decoded_message(2, b" 3"),
        ],
        &number_schema,
        &PayloadFormat::Number,
        7,
    )
    .unwrap();
    let values = batch
        .column(4)
        .as_primitive::<arrow_array::types::Float64Type>();
    assert_eq!(values.value(0), 21.5);
    assert!(values.is_null(1));
    assert!(values.is_null(2), "whitespace is not a number");

    let text_schema = Arc::new(Schema::new(
        number_schema
            .fields()
            .iter()
            .take(4)
            .cloned()
            .chain([Arc::new(Field::new("value", DataType::Utf8, true))])
            .collect::<Vec<_>>(),
    ));
    let batch = messages_to_registry_batch(
        &[
            test_decoded_message(0, b"hello"),
            test_decoded_message(1, &[0xff]),
        ],
        &text_schema,
        &PayloadFormat::Text,
        8,
    )
    .unwrap();
    let values = batch.column(4).as_string::<i32>();
    assert_eq!(values.value(0), "hello");
    assert!(values.is_null(1));
}

#[test]
fn append_export_columns_adds_timestamp_and_partition() {
    let msgs = vec![test_decoded_message(0, b"a"), test_decoded_message(1, b"b")];
    let batch = messages_to_envelope_batch(&msgs).unwrap();
    let base_cols = batch.num_columns();
    let out = append_export_columns(batch, &msgs, Some(3)).unwrap();
    assert_eq!(out.num_columns(), base_cols + 2);

    let ts = out
        .column_by_name(PUBLISH_TS_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
        .unwrap();
    // publish_time is milliseconds; publish_ts is microseconds.
    assert_eq!(ts.value(0), (1720000000_i64) * 1000);
    assert_eq!(
        out.schema()
            .field_with_name(PUBLISH_TS_COLUMN)
            .unwrap()
            .data_type(),
        &publish_ts_type()
    );

    let part = out
        .column_by_name(PARTITION_ID_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .unwrap();
    assert_eq!(part.value(1), 3);

    // A second call does not duplicate the columns.
    let again = append_export_columns(out, &msgs, Some(3)).unwrap();
    assert_eq!(again.num_columns(), base_cols + 2);
}

#[test]
fn partition_of_topic_parses_suffix() {
    assert_eq!(partition_of_topic("/default/orders-part-0"), Some(0));
    assert_eq!(partition_of_topic("/default/orders-part-12"), Some(12));
    assert_eq!(partition_of_topic("/default/orders"), None);
    assert_eq!(partition_of_topic("/default/orders-part-x"), None);
}

// ---------------------------------------------------------------------------
// mode_for_table: an envelope table keeps envelope mode
// ---------------------------------------------------------------------------

fn registry_mode() -> SchemaMode {
    SchemaMode::Registry {
        schema_id: 7,
        schema_version: 1,
        schema: Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)])),
        payload_format: PayloadFormat::Json,
    }
}

fn iceberg_schema_of(arrow: &Schema) -> iceberg::spec::Schema {
    crate::iceberg_schema::arrow_to_iceberg_schema(arrow).unwrap()
}

#[test]
fn envelope_table_keeps_envelope_mode() {
    let table = iceberg_schema_of(&envelope_schema());
    assert!(matches!(
        mode_for_table(registry_mode(), Some(&table)),
        SchemaMode::Envelope
    ));
}

#[test]
fn typed_table_or_no_table_keeps_registry_mode() {
    let typed = iceberg_schema_of(&Schema::new(vec![
        Field::new("offset", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    assert!(matches!(
        mode_for_table(registry_mode(), Some(&typed)),
        SchemaMode::Registry { schema_id: 7, .. }
    ));
    assert!(matches!(
        mode_for_table(registry_mode(), None),
        SchemaMode::Registry { schema_id: 7, .. }
    ));
}

#[test]
fn optional_payload_column_is_not_an_envelope_table() {
    // A typed table that later gained an optional `payload` column (envelope rows
    // written after a binding was removed) stays typed.
    let table = iceberg_schema_of(&Schema::new(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("payload", DataType::Binary, true),
    ]));
    assert!(matches!(
        mode_for_table(registry_mode(), Some(&table)),
        SchemaMode::Registry { .. }
    ));
}
