package com.dlqrevive.redrive;

import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.connector.KafkaConnector;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.nio.charset.StandardCharsets;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * KafkaSourceReader against an embedded broker: records are re-read byte-for-byte by coordinates.
 */
@EmbeddedKafka(partitions = 1, brokerProperties = {"listeners=PLAINTEXT://localhost:0"})
class KafkaSourceReaderTest {

    private KafkaSourceReader reader;
    private String brokers;
    private KafkaCluster cluster;

    @BeforeEach
    void setUp(EmbeddedKafkaBroker embeddedKafka) {
        brokers = embeddedKafka.getBrokersAsString();
        cluster = new KafkaCluster("test", brokers, null);
        reader = new KafkaSourceReader(new KafkaConnector());
    }

    private String newTopic(int partitions) throws Exception {
        String topic = "dlq-" + UUID.randomUUID();
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        }
        return topic;
    }

    private void publish(String topic, int partition, int count) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, partition,
                        ("key-" + i).getBytes(StandardCharsets.UTF_8), new byte[]{0, (byte) i, (byte) 0xff});
                record.headers().add("h", ("v" + i).getBytes(StandardCharsets.UTF_8));
                producer.send(record).get();
            }
        }
    }

    private static RedriveMessage at(String topic, int partition, long offset) {
        return RedriveMessage.builder().topic(topic).partition(partition).offset(offset).build();
    }

    @Test
    @DisplayName("fetches exact key, value bytes and headers for scattered offsets")
    void fetch_byCoordinates() throws Exception {
        String topic = newTopic(1);
        publish(topic, 0, 10);
        List<RedriveMessage> wanted = List.of(at(topic, 0, 7), at(topic, 0, 2), at(topic, 0, 3));

        Map<RedriveMessage, SourceRecord> found = reader.fetch(cluster, wanted);

        assertThat(found).hasSize(3);
        SourceRecord r = found.get(at(topic, 0, 7));
        assertThat(new String(r.key(), StandardCharsets.UTF_8)).isEqualTo("key-7");
        assertThat(r.value()).containsExactly(0, 7, 0xff);
        assertThat(r.headers()).singleElement().satisfies(h -> {
            assertThat(h.key()).isEqualTo("h");
            assertThat(new String(h.value(), StandardCharsets.UTF_8)).isEqualTo("v7");
        });
        assertThat(found.get(at(topic, 0, 2)).value()).containsExactly(0, 2, 0xff);
    }

    @Test
    @DisplayName("offsets past the end, partitions and topics that do not exist are simply absent")
    void fetch_missingCoordinates() throws Exception {
        String topic = newTopic(2);
        publish(topic, 1, 3);
        List<RedriveMessage> wanted = List.of(
                at(topic, 1, 1),            // exists
                at(topic, 1, 50),           // past the end
                at(topic, 0, 0),            // empty partition
                at(topic, 9, 0),            // no such partition
                at("no-such-topic-" + UUID.randomUUID(), 0, 0));

        Map<RedriveMessage, SourceRecord> found = reader.fetch(cluster, wanted);

        assertThat(found.keySet()).containsExactly(at(topic, 1, 1));
    }

    @Test
    @DisplayName("topicIds returns a stable ID per existing topic and skips unknown topics")
    void topicIds() throws Exception {
        String a = newTopic(1);
        String b = newTopic(1);
        String missing = "no-such-topic-" + UUID.randomUUID();

        Map<String, String> ids = reader.topicIds(cluster, Set.of(a, b, missing));

        assertThat(ids).containsOnlyKeys(a, b);
        assertThat(ids.get(a)).isNotBlank().isNotEqualTo(ids.get(b));
        assertThat(reader.topicIds(cluster, Set.of(a))).containsEntry(a, ids.get(a));
    }
}
