package com.dlqrevive.codec;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AvroJsonTest {

    static final Schema ORDER = new Schema.Parser().parse("""
            {"type": "record", "name": "Order", "namespace": "shop", "fields": [
              {"name": "id", "type": "string"},
              {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
              {"name": "qty", "type": "int"},
              {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-millis"}},
              {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "FAILED", "OK"]}},
              {"name": "note", "type": ["null", "string"], "default": null},
              {"name": "tags", "type": {"type": "array", "items": "string"}},
              {"name": "attrs", "type": {"type": "map", "values": "long"}},
              {"name": "customer", "type": {"type": "record", "name": "Customer", "fields": [
                {"name": "name", "type": "string"},
                {"name": "vip", "type": "boolean", "default": false}]}},
              {"name": "raw", "type": "bytes"},
              {"name": "code", "type": {"type": "fixed", "name": "Code", "size": 2}},
              {"name": "score", "type": ["null", "double", "string"]}
            ]}""");

    private final ObjectMapper json = new ObjectMapper();

    private static final String ORDER_JSON = """
            {"id": "o-1", "amount": 12.50, "qty": 3, "ts": 1700000000000, "status": "FAILED", "note": null,
             "tags": ["a", "b"], "attrs": {"x": 1}, "customer": {"name": "Ann", "vip": true},
             "raw": "AAH/", "code": "AQI=", "score": "n/a"}""";

    @Test
    @DisplayName("round-trips every type as plain JSON: unions unwrapped, decimals as numbers, bytes as base64")
    void roundTrip() throws Exception {
        byte[] avro = AvroJson.encode(json.readTree(ORDER_JSON), ORDER);
        JsonNode back = AvroJson.decode(avro, 0, ORDER);

        assertThat(back.get("amount").decimalValue()).isEqualByComparingTo("12.50");
        assertThat(back.get("status").asText()).isEqualTo("FAILED");
        assertThat(back.get("note").isNull()).isTrue();
        assertThat(back.get("score").asText()).isEqualTo("n/a");
        assertThat(back.get("raw").asText()).isEqualTo("AAH/");
        assertThat(back.get("customer").get("vip").asBoolean()).isTrue();
        assertThat(json.readTree(json.writeValueAsString(back))).isEqualTo(json.readTree(back.toString()));
        assertThat(AvroJson.encode(back, ORDER)).isEqualTo(avro);
    }

    @Test
    @DisplayName("missing fields use their default; a missing nullable field becomes null")
    void defaults() throws Exception {
        JsonNode in = json.readTree("""
                {"id": "o", "amount": 1, "qty": 1, "ts": 0, "status": "OK", "tags": [], "attrs": {},
                 "customer": {"name": "B"}, "raw": "", "code": "AAA=", "score": 1.5}""");
        JsonNode back = AvroJson.decode(AvroJson.encode(in, ORDER), 0, ORDER);
        assertThat(back.get("customer").get("vip").asBoolean()).isFalse();
        assertThat(back.get("note").isNull()).isTrue();
        assertThat(back.get("score").asDouble()).isEqualTo(1.5);
    }

    @Test
    @DisplayName("refuses to drop data: unknown fields, missing required fields and wrong types name the path")
    void strict() throws Exception {
        String base = ORDER_JSON.substring(0, ORDER_JSON.lastIndexOf('}'));
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(base + ", \"extra\": 1}"), ORDER))
                .hasMessageContaining("$ has field(s) [extra]").hasMessageContaining("shop.Order");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("\"id\": \"o-1\",", "")), ORDER))
                .hasMessageContaining("$.id is required");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("\"qty\": 3", "\"qty\": \"3\"")), ORDER))
                .hasMessageContaining("$.qty must be int");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("FAILED", "DONE")), ORDER))
                .hasMessageContaining("$.status must be one of [NEW, FAILED, OK]");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("12.50", "12.505")), ORDER))
                .hasMessageContaining("$.amount has more than 2 decimal places");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("\"AQI=\"", "\"AQ==\"")), ORDER))
                .hasMessageContaining("$.code must be exactly 2 bytes");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("[\"a\", \"b\"]", "[\"a\", 2]")), ORDER))
                .hasMessageContaining("$.tags[1] must be string");
        assertThatThrownBy(() -> AvroJson.encode(json.readTree(ORDER_JSON.replace("\"n/a\"", "true")), ORDER))
                .hasMessageContaining("$.score matches none of [null, double, string]");
    }

    @Test
    @DisplayName("fixed-size decimals are sign-extended")
    void fixedDecimal() throws Exception {
        Schema s = new Schema.Parser().parse("""
                {"type": "record", "name": "R", "fields": [{"name": "d", "type":
                  {"type": "fixed", "name": "D", "size": 4, "logicalType": "decimal", "precision": 6, "scale": 1}}]}""");
        JsonNode back = AvroJson.decode(AvroJson.encode(json.readTree("{\"d\": -3.5}"), s), 0, s);
        assertThat(back.get("d").decimalValue()).isEqualByComparingTo("-3.5");
    }
}
