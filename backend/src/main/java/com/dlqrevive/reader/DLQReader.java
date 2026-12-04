package com.dlqrevive.reader;

import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.codec.ValueCodec;
import com.dlqrevive.connector.KafkaConnector;
import com.dlqrevive.connector.KafkaErrors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * DLQReader — Paginated, memory-safe DLQ message reader.
 *
 * ARCHITECTURAL RULES:
 * - Max page size: 100 messages. NEVER load all messages.
 * - Uses assign() + seek(). NEVER subscribe().
 * - NEVER commits offsets. This is read-only browsing.
 * - Consumer is ALWAYS closed in try-finally.
 */
@Service
public class DLQReader {

    private static final Logger log = LoggerFactory.getLogger(DLQReader.class);
    private static final int MAX_PAGE_SIZE = 100;
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(1000);
    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_EMPTY_POLLS = 3;

    private final KafkaConnector kafkaConnector;
    private final ValueCodec codec;

    public DLQReader(KafkaConnector kafkaConnector, ValueCodec codec) {
        this.kafkaConnector = kafkaConnector;
        this.codec = codec;
    }

    /**
     * Names of all non-internal topics, sorted. Also serves as the "test connection" call.
     */
    public List<String> listTopics(KafkaCluster cluster) {
        try (Admin admin = kafkaConnector.createAdmin(cluster)) {
            return admin.listTopics(new ListTopicsOptions().listInternal(false)).names()
                    .get(METADATA_TIMEOUT.toSeconds(), TimeUnit.SECONDS).stream().sorted().toList();
        } catch (ExecutionException e) {
            throw KafkaErrors.translate(e.getCause() instanceof RuntimeException re ? re
                    : new KafkaException(e.getCause()), cluster);
        } catch (java.util.concurrent.TimeoutException e) {
            throw KafkaErrors.translate(new org.apache.kafka.common.errors.TimeoutException(e), cluster);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Interrupted", e);
        } catch (KafkaException e) {
            throw KafkaErrors.translate(e, cluster);
        }
    }

    /**
     * Lists the partitions of a topic with their current beginning and end offsets.
     */
    public List<PartitionSummary> listPartitions(KafkaCluster cluster, String topic) {
        KafkaConsumer<String, String> consumer = openConsumer(cluster, topic + "-partitions");
        try {
            List<TopicPartition> partitions = requireTopic(consumer, topic).stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .sorted(Comparator.comparingInt(TopicPartition::partition))
                    .toList();
            Map<TopicPartition, Long> begin = consumer.beginningOffsets(partitions, METADATA_TIMEOUT);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions, METADATA_TIMEOUT);

            return partitions.stream()
                    .map(tp -> new PartitionSummary(tp.partition(), begin.get(tp), end.get(tp),
                            end.get(tp) - begin.get(tp)))
                    .toList();
        } catch (KafkaException e) {
            throw KafkaErrors.translate(e, cluster);
        } finally {
            consumer.close();
        }
    }

    /**
     * Reads one page of messages from a single partition.
     *
     * <p>Offset-aware: a {@code fromOffset} past the end returns an empty page instead of
     * letting {@code auto.offset.reset} silently jump back to the beginning, and a
     * {@code fromOffset} already removed by retention starts at the first available offset.
     *
     * @param limit messages per page, capped at {@value #MAX_PAGE_SIZE}
     */
    public MessagePage readMessages(KafkaCluster cluster, String topic,
                                    int partition, long fromOffset, int limit) {
        // Hard cap at MAX_PAGE_SIZE — NEVER allow unlimited reads
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_PAGE_SIZE));

        KafkaConsumer<byte[], byte[]> consumer = openRawConsumer(cluster, topic + "-" + partition);
        try {
            List<PartitionInfo> infos = requireTopic(consumer, topic);
            if (infos.stream().noneMatch(info -> info.partition() == partition)) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Partition " + partition +
                        " does not exist; topic '" + topic + "' has " + infos.size() + " partition(s)");
            }

            TopicPartition tp = new TopicPartition(topic, partition);
            long beginning = consumer.beginningOffsets(List.of(tp), METADATA_TIMEOUT).get(tp);
            long end = consumer.endOffsets(List.of(tp), METADATA_TIMEOUT).get(tp);
            long start = Math.max(fromOffset, beginning);

            if (start >= end) {
                return new MessagePage(topic, partition, end, end, beginning, end, false, List.of());
            }

            List<DLQMessage> messages = new ArrayList<>(effectiveLimit);
            kafkaConnector.assignAndSeek(consumer, topic, partition, start);

            int emptyPolls = 0;
            // Stop at the page limit or at the end offset measured above. Empty polls are allowed a
            // few retries because the first poll after assign() often returns nothing.
            while (messages.size() < effectiveLimit && emptyPolls < MAX_EMPTY_POLLS) {
                ConsumerRecords<byte[], byte[]> records = consumer.poll(POLL_TIMEOUT);
                for (ConsumerRecord<byte[], byte[]> record : records.records(tp)) {
                    if (record.offset() >= end || messages.size() >= effectiveLimit) break;
                    messages.add(DLQMessage.from(record, codec.decode(cluster, record.key()),
                            codec.decode(cluster, record.value())));
                }
                if (consumer.position(tp, METADATA_TIMEOUT) >= end) break;
                if (records.isEmpty()) emptyPolls++;
            }

            // NEVER call commitSync() or commitAsync() here — view-only mode.

            long next = messages.isEmpty()
                    ? Math.max(start, Math.min(consumer.position(tp, METADATA_TIMEOUT), end))
                    : messages.get(messages.size() - 1).getOffset() + 1;

            log.info("Read {} messages from {}:{} offsets [{}, {}) of [{}, {})",
                    messages.size(), topic, partition, start, next, beginning, end);
            return new MessagePage(topic, partition, start, next, beginning, end, next < end, messages);

        } catch (KafkaException e) {
            throw KafkaErrors.translate(e, cluster);
        } finally {
            // ALWAYS close the consumer — no resource leaks
            consumer.close();
        }
    }

    private KafkaConsumer<String, String> openConsumer(KafkaCluster cluster, String clientId) {
        try {
            return kafkaConnector.createReadOnlyConsumer(cluster, clientId);
        } catch (KafkaException e) {
            throw KafkaErrors.translate(e, cluster);
        }
    }

    private KafkaConsumer<byte[], byte[]> openRawConsumer(KafkaCluster cluster, String clientId) {
        try {
            return kafkaConnector.createRawReadOnlyConsumer(cluster, clientId);
        } catch (KafkaException e) {
            throw KafkaErrors.translate(e, cluster);
        }
    }

    private List<PartitionInfo> requireTopic(KafkaConsumer<?, ?> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
        if (infos == null || infos.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Topic '" + topic + "' does not exist");
        }
        return infos;
    }
}
