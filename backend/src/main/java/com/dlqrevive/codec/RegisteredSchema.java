package com.dlqrevive.codec;

/**
 * A schema as stored in the registry.
 *
 * @param id     the global schema id (the 4 bytes after the magic byte)
 * @param type   AVRO, JSON or PROTOBUF
 * @param schema the schema text
 */
public record RegisteredSchema(int id, String type, String schema) {
}
