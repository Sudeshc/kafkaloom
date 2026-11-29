// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::integrations::schema_registry::SchemaRegistryClient;
use crate::models::KafkaMessage;
use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value as AvroValue;
use apache_avro::Schema;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Map, Number, Value as JsonValue};
use std::collections::HashMap;
use std::io::Cursor;

/// Decode Confluent Wire Format (`0x00` + 4-byte BE schema ID + Avro binary datum)
/// messages into readable JSON using the cluster's Schema Registry.
pub async fn enrich_avro_messages(
    messages: &mut [KafkaMessage],
    sr_client: &SchemaRegistryClient,
) {
    let mut cache: HashMap<i32, Option<Schema>> = HashMap::new();

    for msg in messages.iter_mut() {
        let Some(sid) = msg.schema_id else {
            continue;
        };
        let Some(b64) = msg.value_base64.as_deref() else {
            continue;
        };
        let Ok(raw) = B64.decode(b64) else {
            continue;
        };
        if raw.len() < 5 || raw[0] != 0x00 {
            continue;
        }

        if !cache.contains_key(&sid) {
            let parsed = match sr_client.get_schema_by_id(sid).await {
                Ok(v) => {
                    let stype = v
                        .get("schemaType")
                        .and_then(|s| s.as_str())
                        .unwrap_or("AVRO");
                    if stype.eq_ignore_ascii_case("AVRO") {
                        v.get("schema")
                            .and_then(|s| s.as_str())
                            .and_then(|s| Schema::parse_str(s).ok())
                    } else {
                        None
                    }
                }
                Err(_) => None,
            };
            cache.insert(sid, parsed);
        }

        if let Some(Some(schema)) = cache.get(&sid) {
            if let Ok(json_str) = decode_avro_datum_to_json(schema, &raw[5..]) {
                msg.value = Some(json_str);
                msg.value_format = "avro".to_string();
            }
        }
    }
}

pub fn decode_avro_datum_to_json(schema: &Schema, payload: &[u8]) -> anyhow::Result<String> {
    let mut cursor = Cursor::new(payload);
    let avro_val = GenericDatumReader::builder(schema)
        .build()?
        .read_value(&mut cursor)?;
    let json_val = avro_to_json(avro_val);
    Ok(serde_json::to_string(&json_val)?)
}

fn avro_to_json(val: AvroValue) -> JsonValue {
    match val {
        AvroValue::Null => JsonValue::Null,
        AvroValue::Boolean(b) => JsonValue::Bool(b),
        AvroValue::Int(i) | AvroValue::Date(i) | AvroValue::TimeMillis(i) => JsonValue::from(i),
        AvroValue::Long(l)
        | AvroValue::TimeMicros(l)
        | AvroValue::TimestampMillis(l)
        | AvroValue::TimestampMicros(l)
        | AvroValue::TimestampNanos(l)
        | AvroValue::LocalTimestampMillis(l)
        | AvroValue::LocalTimestampMicros(l)
        | AvroValue::LocalTimestampNanos(l) => JsonValue::from(l),
        AvroValue::Float(f) => Number::from_f64(f as f64)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        AvroValue::Double(d) => Number::from_f64(d)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        AvroValue::String(s) => JsonValue::String(s),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => {
            JsonValue::String(format!("base64:{}", B64.encode(b)))
        }
        AvroValue::Enum(_, sym) => JsonValue::String(sym),
        AvroValue::Uuid(u) => JsonValue::String(u.to_string()),
        AvroValue::Decimal(d) => JsonValue::String(format!("{d:?}")),
        AvroValue::Duration(d) => JsonValue::String(format!("{d:?}")),
        AvroValue::BigDecimal(bd) => JsonValue::String(bd.to_string()),
        AvroValue::Union(_, inner) => avro_to_json(*inner),
        AvroValue::Array(items) => JsonValue::Array(items.into_iter().map(avro_to_json).collect()),
        AvroValue::Map(map) => {
            let mut obj = Map::new();
            for (k, v) in map {
                obj.insert(k, avro_to_json(v));
            }
            JsonValue::Object(obj)
        }
        AvroValue::Record(fields) => {
            let mut obj = Map::new();
            for (k, v) in fields {
                obj.insert(k, avro_to_json(v));
            }
            JsonValue::Object(obj)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::Record;
    use apache_avro::writer::datum::GenericDatumWriter;

    #[test]
    fn test_avro_binary_to_json_decode() {
        let raw_schema = r#"{
            "type": "record",
            "name": "OrderEvent",
            "fields": [
                {"name": "order_id", "type": "string"},
                {"name": "total_cents", "type": "long"},
                {"name": "region", "type": ["null", "string"], "default": null}
            ]
        }"#;
        let schema = Schema::parse_str(raw_schema).unwrap();
        let mut rec = Record::new(&schema).unwrap();
        rec.put("order_id", "ord-42");
        rec.put("total_cents", 9950i64);
        rec.put("region", Some("us-east"));

        let datum = GenericDatumWriter::builder(&schema)
            .build()
            .unwrap()
            .write_value_to_vec(rec)
            .unwrap();
        let decoded = decode_avro_datum_to_json(&schema, &datum).unwrap();
        let val: JsonValue = serde_json::from_str(&decoded).unwrap();
        assert_eq!(val["order_id"], "ord-42");
        assert_eq!(val["total_cents"], 9950);
        assert_eq!(val["region"], "us-east");
    }
}
