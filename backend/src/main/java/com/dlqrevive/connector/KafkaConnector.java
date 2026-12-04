package com.dlqrevive.connector;

import com.dlqrevive.cluster.KafkaCluster;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Properties;

/**
 * KafkaConnector — Creates configured Kafka clients for a {@link KafkaCluster}.
 *
 * The cluster's own properties (security.protocol, sasl.*, ssl.*, ...) are applied first;
 * the settings DLQ Revive's safety depends on are applied last and cannot be overridden.
 *
 * ARCHITECTURAL RULES:
 * - Uses assign() + seek() ONLY. NEVER subscribe().
 * - NEVER calls commitSync() or commitAsync() in view mode.
 * - All consumers MUST be closed in try-finally blocks by the caller.
 */
@Component
public class KafkaConnector {

    private static final Logger log = LoggerFactory.getLogger(KafkaConnector.class);

    /**
     * Creates a KafkaConsumer configured for read-only DLQ browsing (values decoded as UTF-8 text).
     * The consumer uses assign() mode — it does NOT join any consumer group.
     *
     * @param cluster  the cluster to connect to
     * @param clientId unique client identifier for this connection
     * @return A configured KafkaConsumer ready for assign()+seek() operations
     */
    public KafkaConsumer<String, String> createReadOnlyConsumer(KafkaCluster cluster, String clientId) {
        // StringDeserializer gives the raw text representation for display and JSONata transforms.
        Properties props = readOnlyProps(cluster, clientId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        log.debug("Creating read-only Kafka consumer for cluster {}", cluster);
        return new KafkaConsumer<>(props);
    }

    /**
     * Same as {@link #createReadOnlyConsumer} but returns the exact key/value bytes, so a redrive
     * can republish a record byte-for-byte (Avro, Protobuf and other binary payloads included).
     */
    public KafkaConsumer<byte[], byte[]> createRawReadOnlyConsumer(KafkaCluster cluster, String clientId) {
        Properties props = readOnlyProps(cluster, clientId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return new KafkaConsumer<>(props);
    }

    /** Admin client for metadata lookups (topic list, topic IDs). Caller must close it. */
    public Admin createAdmin(KafkaCluster cluster) {
        Properties props = baseProps(cluster);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        return Admin.create(props);
    }

    /**
     * Producer for redrive: byte-exact, acks=all, idempotent, with bounded timeouts so an
     * unreachable cluster fails in seconds instead of hanging a request. Caller must close it.
     */
    public Producer<byte[], byte[]> createProducer(KafkaCluster cluster) {
        Properties props = baseProps(cluster);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        props.remove(ProducerConfig.TRANSACTIONAL_ID_CONFIG);
        return new KafkaProducer<>(props);
    }

    /** The cluster's own client properties plus its bootstrap servers. */
    private static Properties baseProps(KafkaCluster cluster) {
        Properties props = new Properties();
        props.putAll(cluster.properties());
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers());
        return props;
    }

    private Properties readOnlyProps(KafkaCluster cluster, String clientId) {
        Properties props = baseProps(cluster);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "dlq-revive-" + clientId);
        // No group.id (even if the cluster config sets one) — we use assign() mode, not subscribe(),
        // so we never join a group and never steal partitions from real consumers.
        props.remove(ConsumerConfig.GROUP_ID_CONFIG);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100"); // Hard cap
        // Browsing must never create topics as a side effect of a metadata lookup.
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        return props;
    }

    /**
     * Assigns a consumer to a specific topic partition and seeks to the given
     * offset.
     * This is the ONLY correct way to read DLQ messages in view mode.
     *
     * @param consumer  The Kafka consumer (must NOT be subscribed to any group)
     * @param topic     The DLQ topic name
     * @param partition The partition number
     * @param offset    The starting offset to read from
     */
    public void assignAndSeek(KafkaConsumer<?, ?> consumer, String topic, int partition, long offset) {
        TopicPartition tp = new TopicPartition(topic, partition);
        consumer.assign(List.of(tp));
        consumer.seek(tp, offset);
        log.debug("Assigned to {}:{} at offset {}", topic, partition, offset);
    }
}
