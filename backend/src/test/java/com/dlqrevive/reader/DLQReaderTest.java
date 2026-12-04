package com.dlqrevive.reader;

import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.connector.KafkaConnector;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DLQReader against an embedded Kafka broker. Every test uses its own fresh topic.
 */
@EmbeddedKafka(partitions = 1, brokerProperties = {"listeners=PLAINTEXT://localhost:0"})
class DLQReaderTest {

    private DLQReader dlqReader;
    private String brokers;
    private KafkaCluster cluster;

    @BeforeEach
    void setUp(EmbeddedKafkaBroker embeddedKafka) {
        brokers = embeddedKafka.getBrokersAsString();
        cluster = new KafkaCluster("test", brokers, null);
        dlqReader = new DLQReader(new KafkaConnector(), com.dlqrevive.codec.TestCodecs.noRegistry());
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
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(topic, partition, "key-" + i, "value-" + i);
                record.headers().add("test-header", ("header-value-" + i).getBytes(StandardCharsets.UTF_8));
                producer.send(record).get();
            }
        }
    }

    @Test
    @DisplayName("reads messages with key, value, headers and offsets in order")
    void readMessages_returnsCorrectMessages() throws Exception {
        String topic = newTopic(1);
        publish(topic, 0, 5);

        MessagePage page = dlqReader.readMessages(cluster, topic, 0, 0, 10);

        assertThat(page.messages()).hasSize(5);
        for (int i = 0; i < 5; i++) {
            DLQMessage msg = page.messages().get(i);
            assertThat(msg.getOffset()).isEqualTo(i);
            assertThat(msg.getKey()).isEqualTo("key-" + i);
            assertThat(msg.getValue()).isEqualTo("value-" + i);
            assertThat(msg.getHeaders()).containsEntry("test-header", "header-value-" + i);
        }
        assertThat(page.nextOffset()).isEqualTo(5);
        assertThat(page.hasMore()).isFalse();
    }

    @Test
    @DisplayName("pages through a partition using nextOffset until hasMore is false")
    void readMessages_pagesWithNextOffset() throws Exception {
        String topic = newTopic(1);
        publish(topic, 0, 5);

        MessagePage p1 = dlqReader.readMessages(cluster, topic, 0, 0, 2);
        MessagePage p2 = dlqReader.readMessages(cluster, topic, 0, p1.nextOffset(), 2);
        MessagePage p3 = dlqReader.readMessages(cluster, topic, 0, p2.nextOffset(), 2);

        assertThat(p1.messages()).extracting(DLQMessage::getOffset).containsExactly(0L, 1L);
        assertThat(p1.hasMore()).isTrue();
        assertThat(p2.messages()).extracting(DLQMessage::getOffset).containsExactly(2L, 3L);
        assertThat(p2.hasMore()).isTrue();
        assertThat(p3.messages()).extracting(DLQMessage::getOffset).containsExactly(4L);
        assertThat(p3.hasMore()).isFalse();
        assertThat(p3.endOffset()).isEqualTo(5);
    }

    @Test
    @DisplayName("fromOffset past the end returns an empty page — it must NOT wrap back to offset 0")
    void readMessages_pastEnd_doesNotWrap() throws Exception {
        String topic = newTopic(1);
        publish(topic, 0, 3);

        MessagePage page = dlqReader.readMessages(cluster, topic, 0, 50, 10);

        assertThat(page.messages()).isEmpty();
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextOffset()).isEqualTo(3);
    }

    @Test
    @DisplayName("page size is capped at 100 even if the caller asks for more")
    void readMessages_limitCappedAt100() throws Exception {
        String topic = newTopic(1);
        publish(topic, 0, 120);

        MessagePage page = dlqReader.readMessages(cluster, topic, 0, 0, 5000);

        assertThat(page.messages()).hasSize(100);
        assertThat(page.nextOffset()).isEqualTo(100);
        assertThat(page.hasMore()).isTrue();
    }

    @Test
    @DisplayName("a header with a null value does not break the page")
    void readMessages_nullHeaderValue() throws Exception {
        String topic = newTopic(1);
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, "k", "v");
            record.headers().add("empty", null);
            producer.send(record).get();
        }

        MessagePage page = dlqReader.readMessages(cluster, topic, 0, 0, 10);

        assertThat(page.messages()).hasSize(1);
        assertThat(page.messages().get(0).getHeaders()).containsEntry("empty", null);
    }

    @Test
    @DisplayName("reads a non-zero partition and lists every partition with its offsets")
    void multiPartition_listAndRead() throws Exception {
        String topic = newTopic(3);
        publish(topic, 0, 1);
        publish(topic, 2, 4);

        List<PartitionSummary> partitions = dlqReader.listPartitions(cluster, topic);
        MessagePage page = dlqReader.readMessages(cluster, topic, 2, 0, 10);

        assertThat(partitions).extracting(PartitionSummary::partition).containsExactly(0, 1, 2);
        assertThat(partitions).extracting(PartitionSummary::messageCount).containsExactly(1L, 0L, 4L);
        assertThat(page.partition()).isEqualTo(2);
        assertThat(page.messages()).hasSize(4).allMatch(m -> m.getPartition() == 2);
    }

    @Test
    @DisplayName("unknown partition and unknown topic are 404s, and browsing never auto-creates the topic")
    void missingTopicOrPartition_is404() throws Exception {
        String topic = newTopic(1);
        String missing = "missing-" + UUID.randomUUID();

        assertThatThrownBy(() -> dlqReader.readMessages(cluster, topic, 5, 0, 10))
                .isInstanceOf(ResponseStatusException.class)
                .satisfies(e -> assertThat(((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND))
                .hasMessageContaining("has 1 partition");
        assertThatThrownBy(() -> dlqReader.listPartitions(cluster, missing))
                .isInstanceOf(ResponseStatusException.class)
                .hasMessageContaining("does not exist");

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers))) {
            assertThat(admin.listTopics().names().get()).doesNotContain(missing);
        }
    }

    @Test
    @DisplayName("listTopics returns the cluster's topics, sorted, without internal topics")
    void listTopics() throws Exception {
        String a = newTopic(1);
        String b = newTopic(1);

        List<String> topics = dlqReader.listTopics(cluster);

        assertThat(topics).contains(a, b).isSorted().noneMatch(t -> t.startsWith("__"));
    }

    @Test
    @DisplayName("an unreachable cluster fails fast with 504 instead of hanging")
    void listTopics_unreachable_is504() {
        KafkaCluster dead = new KafkaCluster("dead", "127.0.0.1:1", null);

        assertThatThrownBy(() -> dlqReader.listTopics(dead))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.GATEWAY_TIMEOUT));
    }
}
