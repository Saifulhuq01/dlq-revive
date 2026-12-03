package com.dlqrevive.codec;

/**
 * A value as shown to people and to JSONata.
 *
 * @param format   how the bytes were interpreted
 * @param text     JSON for AVRO / JSON_SCHEMA, the text for TEXT, base64 for PROTOBUF / BINARY, null for NULL
 * @param schemaId the Schema Registry id from the wire format, or null
 * @param note     why the value could not be decoded further (e.g. registry unreachable), or null
 */
public record DecodedValue(ValueFormat format, String text, Integer schemaId, String note) {

    /** Whether a JSONata transform can be applied and the result encoded back. */
    public boolean transformable() {
        return format == ValueFormat.TEXT || format == ValueFormat.AVRO || format == ValueFormat.JSON_SCHEMA;
    }
}
