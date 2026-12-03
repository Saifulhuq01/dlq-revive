package com.dlqrevive.codec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.util.*;

/**
 * Avro binary ⇄ plain JSON, guided by the writer schema.
 *
 * <p>"Plain" JSON is what people expect to write JSONata against: unions are unwrapped (no
 * {@code {"string": "x"}} wrappers as in Avro's own JSON encoding), enums are strings, bytes
 * and fixed are base64, and decimals are JSON numbers. Converting back is strict: a field the
 * schema does not have, a missing field without a default, or a value of the wrong type is an
 * error naming the JSON path — never silently dropped data.
 */
public final class AvroJson {

    private static final JsonNodeFactory NODES = JsonNodeFactory.withExactBigDecimals(true);

    private AvroJson() {
    }

    // ---- binary → JSON ------------------------------------------------------------------

    public static JsonNode decode(byte[] data, int offset, Schema schema) throws IOException {
        Object datum = new GenericDatumReader<>(schema)
                .read(null, DecoderFactory.get().binaryDecoder(data, offset, data.length - offset, null));
        return toJson(datum, schema);
    }

    static JsonNode toJson(Object datum, Schema schema) {
        LogicalType logical = schema.getLogicalType();
        return switch (schema.getType()) {
            case NULL -> NODES.nullNode();
            case BOOLEAN -> NODES.booleanNode((Boolean) datum);
            case INT -> NODES.numberNode((Integer) datum);
            case LONG -> NODES.numberNode((Long) datum);
            case FLOAT -> NODES.numberNode((Float) datum);
            case DOUBLE -> NODES.numberNode((Double) datum);
            case STRING, ENUM -> NODES.textNode(datum.toString());
            case BYTES -> {
                ByteBuffer buffer = ((ByteBuffer) datum).duplicate();
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                yield bytesToJson(bytes, logical);
            }
            case FIXED -> bytesToJson(((GenericFixed) datum).bytes(), logical);
            case ARRAY -> {
                ArrayNode array = NODES.arrayNode();
                for (Object item : (Collection<?>) datum) {
                    array.add(toJson(item, schema.getElementType()));
                }
                yield array;
            }
            case MAP -> {
                ObjectNode object = NODES.objectNode();
                ((Map<?, ?>) datum).forEach((k, v) -> object.set(k.toString(), toJson(v, schema.getValueType())));
                yield object;
            }
            case RECORD -> {
                GenericRecord record = (GenericRecord) datum;
                ObjectNode object = NODES.objectNode();
                for (Schema.Field field : schema.getFields()) {
                    object.set(field.name(), toJson(record.get(field.pos()), field.schema()));
                }
                yield object;
            }
            case UNION -> toJson(datum, schema.getTypes().get(GenericData.get().resolveUnion(schema, datum)));
        };
    }

    private static JsonNode bytesToJson(byte[] bytes, LogicalType logical) {
        if (logical instanceof LogicalTypes.Decimal decimal) {
            return NODES.numberNode(new BigDecimal(new BigInteger(bytes), decimal.getScale()));
        }
        return NODES.textNode(Base64.getEncoder().encodeToString(bytes));
    }

    // ---- JSON → binary ------------------------------------------------------------------

    public static byte[] encode(JsonNode json, Schema schema) {
        Object datum = fromJson(json, schema, "$");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        try {
            new GenericDatumWriter<>(schema).write(datum, encoder);
            encoder.flush();
        } catch (IOException | RuntimeException e) {
            throw new AvroConversionException("$", "cannot be written with this schema: " + e.getMessage());
        }
        return out.toByteArray();
    }

    static Object fromJson(JsonNode node, Schema schema, String path) {
        boolean isNull = node == null || node.isNull() || node.isMissingNode();
        LogicalType logical = schema.getLogicalType();
        switch (schema.getType()) {
            case NULL:
                if (isNull) return null;
                throw mismatch(path, "null", node);
            case UNION:
                return fromUnion(node, schema, path, isNull);
            default:
                if (isNull) throw mismatch(path, describe(schema), node);
        }
        return switch (schema.getType()) {
            case BOOLEAN -> {
                if (!node.isBoolean()) throw mismatch(path, "boolean", node);
                yield node.booleanValue();
            }
            case INT -> {
                if (!node.isIntegralNumber() || !node.canConvertToInt()) throw mismatch(path, "int", node);
                yield node.intValue();
            }
            case LONG -> {
                if (!node.isIntegralNumber() || !node.canConvertToLong()) throw mismatch(path, "long", node);
                yield node.longValue();
            }
            case FLOAT -> {
                if (!node.isNumber()) throw mismatch(path, "float", node);
                yield node.floatValue();
            }
            case DOUBLE -> {
                if (!node.isNumber()) throw mismatch(path, "double", node);
                yield node.doubleValue();
            }
            case STRING -> {
                if (!node.isTextual()) throw mismatch(path, "string", node);
                yield node.textValue();
            }
            case ENUM -> {
                if (!node.isTextual() || !schema.hasEnumSymbol(node.textValue())) {
                    throw new AvroConversionException(path, "must be one of " + schema.getEnumSymbols() + ", got "
                            + node);
                }
                yield new GenericData.EnumSymbol(schema, node.textValue());
            }
            case BYTES -> ByteBuffer.wrap(jsonToBytes(node, logical, -1, path));
            case FIXED -> new GenericData.Fixed(schema, jsonToBytes(node, logical, schema.getFixedSize(), path));
            case ARRAY -> {
                if (!node.isArray()) throw mismatch(path, "array", node);
                List<Object> items = new GenericData.Array<>(node.size(), schema);
                for (int i = 0; i < node.size(); i++) {
                    items.add(fromJson(node.get(i), schema.getElementType(), path + "[" + i + "]"));
                }
                yield items;
            }
            case MAP -> {
                if (!node.isObject()) throw mismatch(path, "map (JSON object)", node);
                Map<String, Object> map = new LinkedHashMap<>();
                node.fields().forEachRemaining(e ->
                        map.put(e.getKey(), fromJson(e.getValue(), schema.getValueType(), path + "." + e.getKey())));
                yield map;
            }
            case RECORD -> fromRecord(node, schema, path);
            default -> throw new IllegalStateException(schema.getType().toString());
        };
    }

    private static Object fromRecord(JsonNode node, Schema schema, String path) {
        if (!node.isObject()) throw mismatch(path, "record " + schema.getName() + " (JSON object)", node);
        Set<String> unknown = new TreeSet<>();
        node.fieldNames().forEachRemaining(unknown::add);
        GenericData.Record record = new GenericData.Record(schema);
        for (Schema.Field field : schema.getFields()) {
            unknown.remove(field.name());
            JsonNode child = node.get(field.name());
            String childPath = path + "." + field.name();
            if (child == null) {
                if (field.hasDefaultValue()) {
                    record.put(field.pos(), GenericData.get().deepCopy(field.schema(),
                            GenericData.get().getDefaultValue(field)));
                    continue;
                }
                if (!acceptsNull(field.schema())) {
                    throw new AvroConversionException(childPath, "is required by schema " + schema.getFullName()
                            + " and has no default");
                }
            }
            record.put(field.pos(), fromJson(child, field.schema(), childPath));
        }
        if (!unknown.isEmpty()) {
            throw new AvroConversionException(path, "has field(s) " + unknown + " that schema " + schema.getFullName()
                    + " does not define. Avro values are re-encoded with the schema they were written with, "
                    + "so new fields cannot be added by a transform.");
        }
        return record;
    }

    private static Object fromUnion(JsonNode node, Schema union, String path, boolean isNull) {
        if (isNull) {
            if (acceptsNull(union)) return null;
            throw mismatch(path, describe(union), node);
        }
        List<String> tried = new ArrayList<>();
        for (Schema branch : union.getTypes()) {
            if (branch.getType() == Schema.Type.NULL) continue;
            try {
                return fromJson(node, branch, path);
            } catch (AvroConversionException e) {
                tried.add(e.getMessage());
            }
        }
        throw new AvroConversionException(path, "matches none of " + describe(union) + ": " + String.join("; ", tried));
    }

    private static byte[] jsonToBytes(JsonNode node, LogicalType logical, int fixedSize, String path) {
        byte[] bytes;
        if (logical instanceof LogicalTypes.Decimal decimal) {
            if (!node.isNumber()) throw mismatch(path, "decimal number", node);
            BigDecimal value;
            try {
                value = node.decimalValue().setScale(decimal.getScale(), RoundingMode.UNNECESSARY);
            } catch (ArithmeticException e) {
                throw new AvroConversionException(path, "has more than " + decimal.getScale() + " decimal places");
            }
            bytes = value.unscaledValue().toByteArray();
            if (fixedSize > 0) {
                if (bytes.length > fixedSize) throw new AvroConversionException(path, "is too large for the decimal");
                byte[] padded = new byte[fixedSize];
                Arrays.fill(padded, 0, fixedSize - bytes.length, (byte) (value.signum() < 0 ? 0xff : 0));
                System.arraycopy(bytes, 0, padded, fixedSize - bytes.length, bytes.length);
                bytes = padded;
            }
            return bytes;
        }
        if (!node.isTextual()) throw mismatch(path, "base64 string", node);
        try {
            bytes = Base64.getDecoder().decode(node.textValue());
        } catch (IllegalArgumentException e) {
            throw new AvroConversionException(path, "is not valid base64");
        }
        if (fixedSize >= 0 && bytes.length != fixedSize) {
            throw new AvroConversionException(path, "must be exactly " + fixedSize + " bytes, got " + bytes.length);
        }
        return bytes;
    }

    private static boolean acceptsNull(Schema schema) {
        return schema.getType() == Schema.Type.NULL || (schema.getType() == Schema.Type.UNION
                && schema.getTypes().stream().anyMatch(s -> s.getType() == Schema.Type.NULL));
    }

    private static String describe(Schema schema) {
        if (schema.getType() == Schema.Type.UNION) {
            return schema.getTypes().stream().map(AvroJson::describe).toList().toString();
        }
        return schema.getType() == Schema.Type.RECORD || schema.getType() == Schema.Type.ENUM
                || schema.getType() == Schema.Type.FIXED ? schema.getName() : schema.getType().getName();
    }

    private static AvroConversionException mismatch(String path, String expected, JsonNode actual) {
        String got = actual == null || actual.isMissingNode() ? "nothing" : actual.getNodeType().toString().toLowerCase()
                + (actual.isValueNode() ? " " + abbreviate(actual.toString()) : "");
        return new AvroConversionException(path, "must be " + expected + ", got " + got);
    }

    private static String abbreviate(String s) {
        return s.length() <= 40 ? s : s.substring(0, 40) + "…";
    }

    /** A JSON value that does not fit the Avro schema; the message starts with the JSON path. */
    public static class AvroConversionException extends RuntimeException {
        public AvroConversionException(String path, String message) {
            super(path + " " + message);
        }
    }
}
