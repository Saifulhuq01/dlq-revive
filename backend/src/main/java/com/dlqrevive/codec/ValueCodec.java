package com.dlqrevive.codec;

import com.dlqrevive.cluster.KafkaCluster;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.springframework.stereotype.Service;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

/**
 * Turns record bytes into text people and JSONata can work with, and transformed text back
 * into bytes in the same format.
 *
 * <p>Schema Registry wire format (magic byte 0, 4-byte schema id, payload) is recognised when
 * the cluster has a {@code schema-registry} configured. Avro is decoded to plain JSON and a
 * transformed value is re-encoded with the <em>same</em> schema id it was written with, so
 * consumers can read it exactly like the original. JSON Schema payloads keep their header.
 * Protobuf is recognised but not decoded: such messages can be redriven unchanged only.
 */
@Service
public class ValueCodec {

    private static final byte MAGIC = 0;
    private static final int HEADER = 5;
    private static final int MAX_PARSED_SCHEMAS = 1000;

    private final SchemaRegistryClient registryClient;
    private final ObjectMapper json = new ObjectMapper();
    private final Map<String, Schema> parsedSchemas = new ConcurrentHashMap<>();

    public ValueCodec(SchemaRegistryClient registryClient) {
        this.registryClient = registryClient;
    }

    /** The result of a transform: what it saw, what it produced, and the bytes to send. */
    public record Transformed(String before, String after, byte[] bytes, ValueFormat format) {
    }

    /** A value that cannot be transformed or does not fit its schema after the transform. */
    public static class CodecException extends RuntimeException {
        public CodecException(String message) {
            super(message);
        }
    }

    public DecodedValue decode(KafkaCluster cluster, byte[] bytes) {
        if (bytes == null) {
            return new DecodedValue(ValueFormat.NULL, null, null, null);
        }
        if (isWireFormat(bytes)) {
            int id = ByteBuffer.wrap(bytes, 1, 4).getInt();
            if (cluster.schemaRegistry() == null) {
                return binary(bytes, id, "Looks like Schema Registry wire format (schema id " + id + "), but cluster '"
                        + cluster.name() + "' has no schema-registry configured");
            }
            RegisteredSchema schema;
            try {
                schema = registryClient.getById(cluster.schemaRegistry(), id);
            } catch (SchemaRegistryException e) {
                return binary(bytes, id, e.getMessage());
            }
            switch (schema.type().toUpperCase()) {
                case "AVRO":
                    try {
                        JsonNode node = AvroJson.decode(bytes, HEADER, avroSchema(cluster, schema));
                        return new DecodedValue(ValueFormat.AVRO, json.writeValueAsString(node), id, null);
                    } catch (Exception e) {
                        return binary(bytes, id, "Could not decode as Avro with schema id " + id + ": " + e.getMessage());
                    }
                case "JSON":
                    String payload = utf8(bytes, HEADER);
                    if (payload != null) {
                        return new DecodedValue(ValueFormat.JSON_SCHEMA, payload, id, null);
                    }
                    return binary(bytes, id, "JSON Schema payload (schema id " + id + ") is not valid UTF-8");
                case "PROTOBUF":
                    return new DecodedValue(ValueFormat.PROTOBUF, base64(bytes), id,
                            "Protobuf is not decoded yet; the message can be redriven unchanged");
                default:
                    return binary(bytes, id, "Unknown schema type " + schema.type());
            }
        }
        String text = utf8(bytes, 0);
        return text != null ? new DecodedValue(ValueFormat.TEXT, text, null, null) : binary(bytes, null, null);
    }

    /**
     * Applies {@code transform} to the decoded value and encodes the result back into the
     * value's own format.
     *
     * @throws CodecException if the value cannot be transformed or the result does not fit
     */
    public Transformed transform(KafkaCluster cluster, byte[] bytes, UnaryOperator<String> transform) {
        DecodedValue decoded = decode(cluster, bytes);
        if (!decoded.transformable()) {
            throw new CodecException(switch (decoded.format()) {
                case NULL -> "Message is a tombstone (null value); nothing to transform";
                case PROTOBUF -> "Protobuf values cannot be transformed yet; redrive without an expression";
                default -> decoded.note() != null
                        ? "Cannot transform this value: " + decoded.note()
                        : "Value is binary (not UTF-8 text); redrive it without an expression";
            });
        }
        String after = transform.apply(decoded.text());
        if (after == null) {
            throw new CodecException("The transform produced no value");
        }
        byte[] out = switch (decoded.format()) {
            case TEXT -> after.getBytes(StandardCharsets.UTF_8);
            case JSON_SCHEMA -> withHeader(decoded.schemaId(), after.getBytes(StandardCharsets.UTF_8));
            case AVRO -> encodeAvro(cluster, decoded.schemaId(), after);
            default -> throw new IllegalStateException(decoded.format().toString());
        };
        return new Transformed(decoded.text(), after, out, decoded.format());
    }

    private byte[] encodeAvro(KafkaCluster cluster, int schemaId, String jsonText) {
        JsonNode node;
        try {
            node = json.readTree(jsonText);
        } catch (Exception e) {
            throw new CodecException("The transform result is not JSON, so it cannot be encoded as Avro");
        }
        Schema schema = avroSchema(cluster, registryClient.getById(cluster.schemaRegistry(), schemaId));
        try {
            return withHeader(schemaId, AvroJson.encode(node, schema));
        } catch (AvroJson.AvroConversionException e) {
            throw new CodecException("The transform result does not fit Avro schema " + schema.getFullName()
                    + " (id " + schemaId + "): " + e.getMessage());
        }
    }

    private Schema avroSchema(KafkaCluster cluster, RegisteredSchema registered) {
        String key = cluster.schemaRegistry().url() + "#" + registered.id();
        Schema schema = parsedSchemas.get(key);
        if (schema == null) {
            schema = new Schema.Parser().parse(registered.schema());
            if (parsedSchemas.size() < MAX_PARSED_SCHEMAS) {
                parsedSchemas.put(key, schema);
            }
        }
        return schema;
    }

    private static boolean isWireFormat(byte[] bytes) {
        return bytes.length >= HEADER && bytes[0] == MAGIC;
    }

    private static byte[] withHeader(int schemaId, byte[] payload) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(payload.length + HEADER);
        out.write(MAGIC);
        out.writeBytes(ByteBuffer.allocate(4).putInt(schemaId).array());
        out.writeBytes(payload);
        return out.toByteArray();
    }

    private static DecodedValue binary(byte[] bytes, Integer schemaId, String note) {
        return new DecodedValue(ValueFormat.BINARY, base64(bytes), schemaId, note);
    }

    private static String base64(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }

    /** Strict UTF-8 decoding: null if the bytes are not valid UTF-8 (instead of U+FFFD garbage). */
    private static String utf8(byte[] bytes, int offset) {
        try {
            CharBuffer chars = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes, offset, bytes.length - offset));
            return chars.toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }
}
