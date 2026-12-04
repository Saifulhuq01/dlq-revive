package com.dlqrevive.codec;

import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.cluster.SchemaRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ValueCodecTest {

    private static final String SCHEMA = """
            {"type": "record", "name": "Payment", "fields": [
              {"name": "id", "type": "string"}, {"name": "amount", "type": "long"},
              {"name": "status", "type": "string"}]}""";

    private final Map<Integer, RegisteredSchema> registry = new HashMap<>();
    private final AtomicInteger lookups = new AtomicInteger();
    private final ValueCodec codec = new ValueCodec((sr, id) -> {
        lookups.incrementAndGet();
        RegisteredSchema s = registry.get(id);
        if (s == null) throw new SchemaRegistryException("Schema id " + id + " is not in the Schema Registry");
        return s;
    });
    private final KafkaCluster withRegistry = new KafkaCluster("c", "b:9092", null,
            new SchemaRegistry("http://sr:8081/", null));
    private final KafkaCluster noRegistry = new KafkaCluster("plain", "b:9092", null);

    private static byte[] wire(int id, byte[] payload) {
        return ByteBuffer.allocate(5 + payload.length).put((byte) 0).putInt(id).put(payload).array();
    }

    private byte[] avro(int id, String jsonText) throws Exception {
        return wire(id, AvroJson.encode(new ObjectMapper().readTree(jsonText), new org.apache.avro.Schema.Parser().parse(SCHEMA)));
    }

    @Test
    @DisplayName("decodes Avro wire format to plain JSON with the schema id")
    void decodeAvro() throws Exception {
        registry.put(7, new RegisteredSchema(7, "AVRO", SCHEMA));
        DecodedValue v = codec.decode(withRegistry, avro(7, "{\"id\":\"p1\",\"amount\":5,\"status\":\"FAILED\"}"));

        assertThat(v.format()).isEqualTo(ValueFormat.AVRO);
        assertThat(v.schemaId()).isEqualTo(7);
        assertThat(v.text()).isEqualTo("{\"id\":\"p1\",\"amount\":5,\"status\":\"FAILED\"}");
        assertThat(v.transformable()).isTrue();
    }

    @Test
    @DisplayName("a transformed Avro value is re-encoded with the same schema id")
    void transformAvro() throws Exception {
        registry.put(7, new RegisteredSchema(7, "AVRO", SCHEMA));
        byte[] original = avro(7, "{\"id\":\"p1\",\"amount\":5,\"status\":\"FAILED\"}");

        ValueCodec.Transformed t = codec.transform(withRegistry, original, s -> s.replace("FAILED", "RETRY"));

        assertThat(t.format()).isEqualTo(ValueFormat.AVRO);
        assertThat(t.bytes()).startsWith(0, 0, 0, 0, 7);
        assertThat(codec.decode(withRegistry, t.bytes()).text()).contains("\"status\":\"RETRY\"");
        assertThat(t.bytes()).isEqualTo(avro(7, "{\"id\":\"p1\",\"amount\":5,\"status\":\"RETRY\"}"));
    }

    @Test
    @DisplayName("a transform result that does not fit the schema is rejected with the reason")
    void transformAvro_schemaMismatch() throws Exception {
        registry.put(7, new RegisteredSchema(7, "AVRO", SCHEMA));
        byte[] original = avro(7, "{\"id\":\"p1\",\"amount\":5,\"status\":\"FAILED\"}");

        assertThatThrownBy(() -> codec.transform(withRegistry, original, s -> s.replace("}", ",\"retried\":true}")))
                .isInstanceOf(ValueCodec.CodecException.class)
                .hasMessageContaining("does not fit Avro schema Payment (id 7)")
                .hasMessageContaining("[retried]");
        assertThatThrownBy(() -> codec.transform(withRegistry, original, s -> "not json"))
                .hasMessageContaining("not JSON");
    }

    @Test
    @DisplayName("JSON Schema payloads are shown without the header and keep it after a transform")
    void jsonSchema() {
        registry.put(3, new RegisteredSchema(3, "JSON", "{}"));
        byte[] original = wire(3, "{\"a\":1}".getBytes(StandardCharsets.UTF_8));

        DecodedValue v = codec.decode(withRegistry, original);
        assertThat(v.format()).isEqualTo(ValueFormat.JSON_SCHEMA);
        assertThat(v.text()).isEqualTo("{\"a\":1}");

        byte[] out = codec.transform(withRegistry, original, s -> "{\"a\":2}").bytes();
        assertThat(out).isEqualTo(wire(3, "{\"a\":2}".getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    @DisplayName("Protobuf is recognised but not decoded; transforming it is refused")
    void protobuf() {
        registry.put(4, new RegisteredSchema(4, "PROTOBUF", "syntax = \"proto3\";"));
        byte[] original = wire(4, new byte[]{0, 8, 1});

        DecodedValue v = codec.decode(withRegistry, original);
        assertThat(v.format()).isEqualTo(ValueFormat.PROTOBUF);
        assertThat(Base64.getDecoder().decode(v.text())).isEqualTo(original);
        assertThatThrownBy(() -> codec.transform(withRegistry, original, s -> s))
                .hasMessageContaining("Protobuf values cannot be transformed yet");
    }

    @Test
    @DisplayName("wire format without a configured registry, or with an unknown id, is shown as base64 with the reason")
    void notDecodable() throws Exception {
        byte[] original = avro(9, "{\"id\":\"p1\",\"amount\":5,\"status\":\"x\"}");

        DecodedValue none = codec.decode(noRegistry, original);
        assertThat(none.format()).isEqualTo(ValueFormat.BINARY);
        assertThat(none.schemaId()).isEqualTo(9);
        assertThat(none.note()).contains("has no schema-registry configured");
        assertThat(lookups).hasValue(0);

        DecodedValue unknown = codec.decode(withRegistry, original);
        assertThat(unknown.note()).contains("Schema id 9 is not in the Schema Registry");
        assertThatThrownBy(() -> codec.transform(withRegistry, original, s -> s))
                .hasMessageContaining("Cannot transform this value: Schema id 9");
    }

    @Test
    @DisplayName("text stays text; invalid UTF-8 becomes base64; null is a tombstone")
    void textBinaryNull() {
        assertThat(codec.decode(noRegistry, "héllo".getBytes(StandardCharsets.UTF_8)))
                .isEqualTo(new DecodedValue(ValueFormat.TEXT, "héllo", null, null));

        byte[] bin = {(byte) 0xc3, (byte) 0x28, 1};
        DecodedValue b = codec.decode(noRegistry, bin);
        assertThat(b.format()).isEqualTo(ValueFormat.BINARY);
        assertThat(b.text()).isEqualTo(Base64.getEncoder().encodeToString(bin));
        assertThatThrownBy(() -> codec.transform(noRegistry, bin, s -> s)).hasMessageContaining("binary");

        assertThat(codec.decode(noRegistry, null).format()).isEqualTo(ValueFormat.NULL);
        assertThatThrownBy(() -> codec.transform(noRegistry, null, s -> s)).hasMessageContaining("tombstone");

        assertThat(codec.transform(noRegistry, "{\"a\":1}".getBytes(StandardCharsets.UTF_8), s -> s.replace("1", "2"))
                .bytes()).asString(StandardCharsets.UTF_8).isEqualTo("{\"a\":2}");
    }
}
