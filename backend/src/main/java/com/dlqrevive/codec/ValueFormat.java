package com.dlqrevive.codec;

/** How a record value (or key) was decoded for display and transforms. */
public enum ValueFormat {
    /** Tombstone. */
    NULL,
    /** UTF-8 text (usually JSON). */
    TEXT,
    /** Schema Registry wire format, Avro schema — shown as plain JSON. */
    AVRO,
    /** Schema Registry wire format, JSON Schema — the JSON payload after the 5-byte header. */
    JSON_SCHEMA,
    /** Schema Registry wire format, Protobuf — not decoded; shown as base64. */
    PROTOBUF,
    /** Anything else that is not valid UTF-8 — shown as base64. */
    BINARY
}
