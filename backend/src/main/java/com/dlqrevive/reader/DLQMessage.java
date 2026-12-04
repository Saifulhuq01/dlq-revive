package com.dlqrevive.reader;

import com.dlqrevive.codec.DecodedValue;
import com.dlqrevive.codec.ValueFormat;
import lombok.Builder;
import lombok.Data;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Represents a single DLQ message with its Kafka metadata. Key and value are decoded for
 * display ({@link com.dlqrevive.codec.ValueCodec}); redrive always re-reads the original bytes.
 */
@Data
@Builder
public class DLQMessage {
    private String topic;
    private int partition;
    private long offset;
    private String key;
    private String value;
    private long timestamp;
    private Map<String, String> headers;
    /** How {@link #value} was decoded: TEXT, AVRO, JSON_SCHEMA, PROTOBUF, BINARY (base64) or NULL. */
    private ValueFormat valueFormat;
    /** Schema Registry id of the value, if it uses the wire format. */
    private Integer valueSchemaId;
    /** Why the value is shown as base64 although it looked decodable, or null. */
    private String valueNote;
    private ValueFormat keyFormat;

    public static DLQMessage from(ConsumerRecord<?, ?> record, DecodedValue key, DecodedValue value) {
        Map<String, String> headersMap = new LinkedHashMap<>();
        if (record.headers() != null) {
            record.headers().forEach(header ->
                    // Kafka allows null header values; one such header must not break the whole page.
                    headersMap.put(header.key(),
                            header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8)));
        }

        return DLQMessage.builder()
                .topic(record.topic())
                .partition(record.partition())
                .offset(record.offset())
                .key(key.text())
                .keyFormat(key.format())
                .value(value.text())
                .valueFormat(value.format())
                .valueSchemaId(value.schemaId())
                .valueNote(value.note())
                .timestamp(record.timestamp())
                .headers(headersMap)
                .build();
    }
}
