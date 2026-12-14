//! Schema mapping — converts Danube `StreamMessage` values into Arrow `RecordBatch`.
//!
//! Two modes, matching the WarpStream / AutoMQ pattern:
//!
//! 1. **Registry** — The topic has a registered schema (JSON Schema, Avro, etc.)
//!    in Danube's Schema Registry. Messages carry `schema_id` / `schema_version`
//!    which the [`SchemaResolver`](crate::schema_resolver) uses to fetch the
//!    schema definition and convert it to a typed Arrow schema.
//!
//! 2. **Envelope** (fallback) — No schema is registered. Every message becomes
//!    a row with fixed metadata columns + an opaque binary payload. Analytics
//!    engines can query metadata but need to parse the payload themselves.

use arrow_array::builder::{BinaryBuilder, Int64Builder, StringBuilder};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

/// How message payloads are encoded on the wire.
///
/// This determines how `messages_to_registry_batch` decodes each message's
/// payload bytes before feeding them to the Arrow batch builder.
#[derive(Debug, Clone)]
pub enum PayloadFormat {
    /// Payloads are JSON text — can be fed directly to `arrow_json::ReaderBuilder`.
    Json,
    /// Payloads are raw Avro datums, decoded directly to Arrow via
    /// `arrow_avro::reader::Decoder` (framed with a Confluent header internally).
    Avro {
        /// Avro schema JSON, exactly as registered.
        schema_json: String,
    },
    /// `number` payloads: UTF-8 decimal text into one Float64 `value` column.
    Number,
    /// `string` payloads: UTF-8 text into one Utf8 `value` column.
    Text,
}

/// The resolved schema mode for a topic.
#[derive(Debug, Clone)]
pub enum SchemaMode {
    /// Fixed envelope schema — message metadata + raw payload.
    Envelope,
    /// Schema from registry — payload fields promoted to typed Arrow columns.
    Registry {
        /// Schema ID from the Danube Schema Registry.
        schema_id: u64,
        /// Schema version from the Danube Schema Registry.
        schema_version: u32,
        /// Arrow schema with metadata columns + registry-defined payload columns.
        schema: Arc<Schema>,
        /// How the payload bytes are encoded (JSON text or Avro binary).
        payload_format: PayloadFormat,
    },
}

/// The envelope's raw payload column. Required, so its presence marks an envelope table.
pub const ENVELOPE_PAYLOAD_COLUMN: &str = "payload";

/// The mode to export with, given the table's current schema (`None`: no table yet).
///
/// A table with a required `payload` column was created in envelope mode and keeps
/// it: typed batches lack that column, so writing them would fail on every retry.
pub fn mode_for_table(
    resolved: SchemaMode,
    table_schema: Option<&iceberg::spec::Schema>,
) -> SchemaMode {
    let is_envelope_table = table_schema
        .and_then(|s| s.field_by_name(ENVELOPE_PAYLOAD_COLUMN))
        .is_some_and(|f| f.required);
    if is_envelope_table {
        SchemaMode::Envelope
    } else {
        resolved
    }
}

/// Build the fixed envelope Arrow schema.
///
/// Every Danube message can be represented as this schema — it's the
/// universal fallback when no schema is registered in the registry.
pub fn envelope_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("offset", DataType::Int64, false),
        Field::new("publish_time", DataType::Int64, false),
        Field::new("producer_name", DataType::Utf8, false),
        Field::new("routing_key", DataType::Utf8, true),
        Field::new("schema_id", DataType::Int64, true),
        Field::new("schema_version", DataType::Int64, true),
        Field::new(ENVELOPE_PAYLOAD_COLUMN, DataType::Binary, false),
        Field::new("attributes_json", DataType::Utf8, true),
    ]))
}

// ============================================================================
// RecordBatch builders
// ============================================================================

/// Convert messages to a RecordBatch using the envelope schema.
pub fn messages_to_envelope_batch(
    messages: &[crate::segment_reader::DecodedMessage],
) -> anyhow::Result<RecordBatch> {
    let schema = envelope_schema();

    let mut offsets = Int64Builder::with_capacity(messages.len());
    let mut publish_times = Int64Builder::with_capacity(messages.len());
    let mut producers = StringBuilder::with_capacity(messages.len(), messages.len() * 32);
    let mut routing_keys = StringBuilder::with_capacity(messages.len(), messages.len() * 16);
    let mut schema_ids = Int64Builder::with_capacity(messages.len());
    let mut schema_versions = Int64Builder::with_capacity(messages.len());
    let mut payloads = BinaryBuilder::with_capacity(messages.len(), messages.len() * 256);
    let mut attributes = StringBuilder::with_capacity(messages.len(), messages.len() * 64);

    for dm in messages {
        let msg = &dm.message;
        offsets.append_value(dm.offset as i64);
        publish_times.append_value(msg.publish_time as i64);
        producers.append_value(&msg.producer_name);

        match &msg.routing_key {
            Some(k) => routing_keys.append_value(k),
            None => routing_keys.append_null(),
        }

        match msg.schema_id {
            Some(id) => schema_ids.append_value(id as i64),
            None => schema_ids.append_null(),
        }

        match msg.schema_version {
            Some(v) => schema_versions.append_value(v as i64),
            None => schema_versions.append_null(),
        }

        payloads.append_value(&msg.payload);

        if msg.attributes.is_empty() {
            attributes.append_null();
        } else {
            let json = serde_json::to_string(&msg.attributes)?;
            attributes.append_value(&json);
        }
    }

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(offsets.finish()),
            Arc::new(publish_times.finish()),
            Arc::new(producers.finish()),
            Arc::new(routing_keys.finish()),
            Arc::new(schema_ids.finish()),
            Arc::new(schema_versions.finish()),
            Arc::new(payloads.finish()),
            Arc::new(attributes.finish()),
        ],
    )?;

    Ok(batch)
}

/// Convert messages to a RecordBatch using a registry-defined schema.
///
/// Message metadata (offset, publish_time, producer_name, routing_key) are
/// always included as the first 4 columns. The remaining columns come from
/// the registry schema.
///
/// The `payload_format` determines how payload bytes are decoded:
/// - **JSON**: fed directly to `arrow_json::ReaderBuilder`.
/// - **Avro**: each raw datum is wrapped in a Confluent wire-format frame
///   (`0x00` + 4-byte BE schema_id + Avro body) and decoded directly to Arrow
///   via `arrow_avro::reader::Decoder` — no intermediate JSON conversion.
pub fn messages_to_registry_batch(
    messages: &[crate::segment_reader::DecodedMessage],
    schema: &Arc<Schema>,
    payload_format: &PayloadFormat,
    schema_id: u64,
) -> anyhow::Result<RecordBatch> {
    let n = messages.len();

    // Metadata columns (built manually — not part of the payload)
    let mut offsets = Int64Builder::with_capacity(n);
    let mut publish_times = Int64Builder::with_capacity(n);
    let mut producers = StringBuilder::with_capacity(n, n * 32);
    let mut routing_keys = StringBuilder::with_capacity(n, n * 16);

    for dm in messages {
        let msg = &dm.message;
        offsets.append_value(dm.offset as i64);
        publish_times.append_value(msg.publish_time as i64);
        producers.append_value(&msg.producer_name);
        match &msg.routing_key {
            Some(k) => routing_keys.append_value(k),
            None => routing_keys.append_null(),
        }
    }

    // Build the payload-only schema (skip the 4 metadata columns)
    let payload_fields: Vec<arrow_schema::FieldRef> =
        schema.fields().iter().skip(4).cloned().collect();
    let payload_schema = Arc::new(Schema::new(payload_fields));

    // Build the payload RecordBatch according to the wire format
    let payload_batch = match payload_format {
        PayloadFormat::Json => decode_json_payloads(messages, &payload_schema)?,
        PayloadFormat::Avro { schema_json } => {
            decode_avro_payloads(messages, schema_json, schema_id)?
        }
        PayloadFormat::Number => decode_number_payloads(messages, &payload_schema)?,
        PayloadFormat::Text => decode_text_payloads(messages, &payload_schema)?,
    };

    // Merge: metadata columns + payload columns → final RecordBatch
    let mut arrays: Vec<Arc<dyn arrow_array::Array>> = vec![
        Arc::new(offsets.finish()),
        Arc::new(publish_times.finish()),
        Arc::new(producers.finish()),
        Arc::new(routing_keys.finish()),
    ];

    for i in 0..payload_batch.num_columns() {
        arrays.push(payload_batch.column(i).clone());
    }

    let batch = RecordBatch::try_new(schema.clone(), arrays)?;
    Ok(batch)
}

/// Decode JSON text payloads into a payload-only RecordBatch.
///
/// Each message's payload is expected to be a JSON object. Invalid JSON
/// payloads emit an empty object `{}` so the row gets null values for all
/// fields rather than failing the entire batch.
fn decode_json_payloads(
    messages: &[crate::segment_reader::DecodedMessage],
    payload_schema: &Arc<Schema>,
) -> anyhow::Result<RecordBatch> {
    let n = messages.len();
    let mut json_lines: Vec<u8> = Vec::with_capacity(n * 256);

    for dm in messages {
        if serde_json::from_slice::<serde_json::Value>(&dm.message.payload).is_ok() {
            json_lines.extend_from_slice(&dm.message.payload);
        } else {
            json_lines.extend_from_slice(b"{}");
        }
        json_lines.push(b'\n');
    }

    let cursor = std::io::Cursor::new(json_lines);
    let mut reader = arrow_json::ReaderBuilder::new(payload_schema.clone())
        .with_batch_size(n)
        .build(cursor)?;

    let batch = reader
        .next()
        .transpose()?
        .unwrap_or_else(|| RecordBatch::new_empty(payload_schema.clone()));

    Ok(batch)
}

/// `number` payloads into a one-column (`value: Float64`) batch. A payload that
/// is not a finite decimal number becomes a null value; the row stays.
fn decode_number_payloads(
    messages: &[crate::segment_reader::DecodedMessage],
    payload_schema: &Arc<Schema>,
) -> anyhow::Result<RecordBatch> {
    let mut values = arrow_array::builder::Float64Builder::with_capacity(messages.len());
    for dm in messages {
        let parsed = std::str::from_utf8(&dm.message.payload)
            .ok()
            .filter(|t| !t.is_empty() && t.trim() == *t)
            .and_then(|t| t.parse::<f64>().ok())
            .filter(|v| v.is_finite());
        values.append_option(parsed);
    }
    Ok(RecordBatch::try_new(
        payload_schema.clone(),
        vec![Arc::new(values.finish())],
    )?)
}

/// `string` payloads into a one-column (`value: Utf8`) batch. Invalid UTF-8
/// becomes a null value; the row stays.
fn decode_text_payloads(
    messages: &[crate::segment_reader::DecodedMessage],
    payload_schema: &Arc<Schema>,
) -> anyhow::Result<RecordBatch> {
    let mut values = StringBuilder::with_capacity(messages.len(), messages.len() * 32);
    for dm in messages {
        values.append_option(std::str::from_utf8(&dm.message.payload).ok());
    }
    Ok(RecordBatch::try_new(
        payload_schema.clone(),
        vec![Arc::new(values.finish())],
    )?)
}

/// Decode raw Avro datums to a payload-only RecordBatch with one row per message.
///
/// Each payload is first checked with `apache_avro` (whole datum, no trailing
/// bytes). Valid ones are decoded to Arrow by `arrow_avro` (framed with a Confluent
/// header, which its decoder expects). A corrupt payload becomes a row of nulls, so
/// one bad message never drops or shifts other rows.
fn decode_avro_payloads(
    messages: &[crate::segment_reader::DecodedMessage],
    avro_schema_json: &str,
    schema_id: u64,
) -> anyhow::Result<RecordBatch> {
    let checker = apache_avro::Schema::parse_str(avro_schema_json)
        .map_err(|e| anyhow::anyhow!("invalid Avro schema: {}", e))?;

    let mut store = arrow_avro::schema::SchemaStore::new_with_type(
        arrow_avro::schema::FingerprintAlgorithm::Id,
    );
    store.set(
        arrow_avro::schema::Fingerprint::Id(schema_id as u32),
        arrow_avro::schema::AvroSchema::new(avro_schema_json.to_string()),
    )?;
    let mut decoder = arrow_avro::reader::ReaderBuilder::new()
        .with_writer_schema_store(store)
        .with_batch_size(messages.len().max(1))
        .build_decoder()?;

    // Row i of the output takes decoded row `rows[i]`, or nulls when None.
    let mut rows: Vec<Option<u32>> = Vec::with_capacity(messages.len());
    let mut decoded: u32 = 0;
    let confluent_id = (schema_id as u32).to_be_bytes();
    for dm in messages {
        let payload = &dm.message.payload;
        if let Err(e) = check_avro_datum(&checker, payload) {
            tracing::warn!(offset = dm.offset, error = %e, "corrupt Avro payload, exporting a null row");
            rows.push(None);
            continue;
        }
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(0x00);
        frame.extend_from_slice(&confluent_id);
        frame.extend_from_slice(payload);
        match decoder.decode(&frame) {
            Ok(consumed) if consumed == frame.len() => {
                rows.push(Some(decoded));
                decoded += 1;
            }
            Ok(_) | Err(_) => {
                anyhow::bail!(
                    "Avro decoder disagreed with validation at offset {}; batch not exported",
                    dm.offset
                );
            }
        }
    }

    let Some(batch) = decoder.flush()? else {
        // Nothing decodable: every row is null.
        let schema = decoder_schema(avro_schema_json, schema_id)?;
        return null_rows(&schema, rows.len());
    };
    if rows.iter().all(Option::is_some) {
        return Ok(batch);
    }
    let indices = arrow_array::UInt32Array::from(rows);
    let columns = batch
        .columns()
        .iter()
        .map(|c| arrow_select::take::take(c.as_ref(), &indices, None))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(nullable(&batch.schema()), columns)?)
}

fn check_avro_datum(schema: &apache_avro::Schema, payload: &[u8]) -> anyhow::Result<()> {
    let mut cursor = std::io::Cursor::new(payload);
    apache_avro::from_avro_datum(schema, &mut cursor, None)?;
    if cursor.position() as usize != payload.len() {
        anyhow::bail!(
            "{} trailing bytes after the datum",
            payload.len() - cursor.position() as usize
        );
    }
    Ok(())
}

/// Arrow schema the Avro decoder produces, for a batch with no decodable row.
fn decoder_schema(avro_schema_json: &str, schema_id: u64) -> anyhow::Result<Arc<Schema>> {
    let mut store = arrow_avro::schema::SchemaStore::new_with_type(
        arrow_avro::schema::FingerprintAlgorithm::Id,
    );
    store.set(
        arrow_avro::schema::Fingerprint::Id(schema_id as u32),
        arrow_avro::schema::AvroSchema::new(avro_schema_json.to_string()),
    )?;
    let decoder = arrow_avro::reader::ReaderBuilder::new()
        .with_writer_schema_store(store)
        .build_decoder()?;
    Ok(decoder.schema())
}

/// `schema` with every top-level field nullable (a corrupt row is all nulls).
fn nullable(schema: &Schema) -> Arc<Schema> {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ))
}

/// `n` all-null rows with the columns of `schema`.
fn null_rows(schema: &Schema, n: usize) -> anyhow::Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|f| arrow_array::new_null_array(f.data_type(), n))
        .collect();
    Ok(RecordBatch::try_new(nullable(schema), columns)?)
}

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;

// ============================================================================
// Export columns (appended to every batch)
// ============================================================================

/// Publish time as an Iceberg `timestamptz` (microseconds, UTC). Tables are
/// partitioned by `day(publish_ts)` by default. `publish_time` keeps the raw
/// milliseconds for existing queries.
pub const PUBLISH_TS_COLUMN: &str = "publish_ts";

/// Danube partition number for partitioned topics (`-part-N`), null otherwise.
pub const PARTITION_ID_COLUMN: &str = "partition_id";

/// Arrow type of [`PUBLISH_TS_COLUMN`].
pub fn publish_ts_type() -> DataType {
    DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()))
}

/// Appends [`PUBLISH_TS_COLUMN`] and [`PARTITION_ID_COLUMN`] to `batch`.
///
/// `publish_time` is in milliseconds since the epoch. A column is skipped when
/// the batch already has a field with that name (a registry schema field).
pub fn append_export_columns(
    batch: RecordBatch,
    messages: &[crate::segment_reader::DecodedMessage],
    partition_id: Option<i32>,
) -> anyhow::Result<RecordBatch> {
    use arrow_array::{Int32Array, TimestampMicrosecondArray};

    let schema = batch.schema();
    let mut fields: Vec<arrow_schema::FieldRef> = schema.fields().iter().cloned().collect();
    let mut columns: Vec<Arc<dyn arrow_array::Array>> = batch.columns().to_vec();
    let has = |name: &str| schema.fields().iter().any(|f| f.name() == name);

    if !has(PUBLISH_TS_COLUMN) {
        let values: Vec<i64> = messages
            .iter()
            .map(|m| (m.message.publish_time as i64).saturating_mul(1000))
            .collect();
        fields.push(Arc::new(Field::new(
            PUBLISH_TS_COLUMN,
            publish_ts_type(),
            false,
        )));
        columns.push(Arc::new(
            TimestampMicrosecondArray::from(values).with_timezone("UTC"),
        ));
    }
    if !has(PARTITION_ID_COLUMN) {
        fields.push(Arc::new(Field::new(
            PARTITION_ID_COLUMN,
            DataType::Int32,
            true,
        )));
        columns.push(Arc::new(Int32Array::from(vec![
            partition_id;
            messages.len()
        ])));
    }

    Ok(RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
    )?)
}

/// Returns the partition number of a partitioned-topic path (`/ns/orders-part-3` → 3).
pub fn partition_of_topic(topic: &str) -> Option<i32> {
    let (_, suffix) = topic.rsplit_once("-part-")?;
    suffix.parse().ok()
}
