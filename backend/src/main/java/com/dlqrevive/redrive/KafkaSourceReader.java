package com.dlqrevive.redrive;

import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.connector.KafkaConnector;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Reads original DLQ records by (topic, partition, offset) with assign()+seek() — read-only,
 * no consumer group, no commits. Records are fetched partition by partition in offset order,
 * so contiguous offsets are served by a single poll.
 */
@Component
public class KafkaSourceReader implements SourceReader {

    private static final Duration POLL_TIMEOUT = Duration.ofMillis(1000);
    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_EMPTY_POLLS = 3;

    private final KafkaConnector kafkaConnector;

    public KafkaSourceReader(KafkaConnector kafkaConnector) {
        this.kafkaConnector = kafkaConnector;
    }

    @Override
    public Map<String, String> topicIds(KafkaCluster cluster, Set<String> topics) {
        Map<String, String> ids = new HashMap<>();
        try (Admin admin = kafkaConnector.createAdmin(cluster)) {
            for (String topic : topics) {
                try {
                    TopicDescription description = admin.describeTopics(List.of(topic))
                            .allTopicNames().get(METADATA_TIMEOUT.toSeconds(), TimeUnit.SECONDS).get(topic);
                    ids.put(topic, description.topicId().toString());
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
                        throw new IllegalStateException("Could not describe topic '" + topic + "': "
                                + e.getCause(), e.getCause());
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while describing topics", e);
        } catch (java.util.concurrent.TimeoutException e) {
            throw new org.apache.kafka.common.errors.TimeoutException(
                    "Timed out reaching cluster " + cluster, e);
        }
        return ids;
    }

    @Override
    public Map<RedriveMessage, SourceRecord> fetch(KafkaCluster cluster, Collection<RedriveMessage> messages) {
        Map<RedriveMessage, SourceRecord> found = new HashMap<>();
        Map<TopicPartition, TreeSet<Long>> wanted = messages.stream().collect(Collectors.groupingBy(
                m -> new TopicPartition(m.getTopic(), m.getPartition()),
                Collectors.mapping(RedriveMessage::getOffset, Collectors.toCollection(TreeSet::new))));

        try (KafkaConsumer<byte[], byte[]> consumer =
                     kafkaConnector.createRawReadOnlyConsumer(cluster, "redrive-" + UUID.randomUUID())) {
            for (Map.Entry<TopicPartition, TreeSet<Long>> entry : wanted.entrySet()) {
                TopicPartition tp = entry.getKey();
                TreeSet<Long> offsets = entry.getValue();
                if (consumer.partitionsFor(tp.topic(), METADATA_TIMEOUT).stream()
                        .noneMatch(p -> p.partition() == tp.partition())) {
                    continue; // topic or partition does not exist: every message in it is "not found"
                }
                long end = consumer.endOffsets(List.of(tp), METADATA_TIMEOUT).get(tp);
                consumer.assign(List.of(tp));

                Map<Long, SourceRecord> fromPartition = new HashMap<>();
                for (long offset : offsets) {
                    if (fromPartition.containsKey(offset) || offset >= end) continue;
                    consumer.seek(tp, offset);
                    int emptyPolls = 0;
                    // Poll until we've read past this offset; keep any other wanted offsets we see on the way.
                    while (emptyPolls < MAX_EMPTY_POLLS && consumer.position(tp, METADATA_TIMEOUT) <= offset) {
                        ConsumerRecords<byte[], byte[]> records = consumer.poll(POLL_TIMEOUT);
                        if (records.isEmpty()) emptyPolls++;
                        for (ConsumerRecord<byte[], byte[]> r : records.records(tp)) {
                            if (offsets.contains(r.offset())) {
                                List<Header> headers = new ArrayList<>();
                                r.headers().forEach(headers::add);
                                fromPartition.put(r.offset(), new SourceRecord(r.key(), r.value(), headers));
                            }
                        }
                    }
                }
                for (RedriveMessage m : messages) {
                    if (m.getTopic().equals(tp.topic()) && m.getPartition() == tp.partition()
                            && fromPartition.containsKey(m.getOffset())) {
                        found.put(m, fromPartition.get(m.getOffset()));
                    }
                }
            }
        }
        return found;
    }
}
