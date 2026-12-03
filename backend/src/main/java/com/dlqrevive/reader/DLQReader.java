package com.dlqrevive.reader;

import com.dlqrevive.connector.KafkaConnector;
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
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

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

    public DLQReader(KafkaConnector kafkaConnector) {
        this.kafkaConnector = kafkaConnector;
    }

    /**
     * Lists the partitions of a topic with their current beginning and end offsets.
     */
    public List<PartitionSummary> listPartitions(String bootstrapServers, String topic) {
        KafkaConsumer<String, String> consumer = openConsumer(bootstrapServers, topic + "-partitions");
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
            throw translate(e, bootstrapServers);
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
    public MessagePage readMessages(String bootstrapServers, String topic,
                                    int partition, long fromOffset, int limit) {
        // Hard cap at MAX_PAGE_SIZE — NEVER allow unlimited reads
        int effectiveLimit = Math.max(1, Math.min(limit, MAX_PAGE_SIZE));

        KafkaConsumer<String, String> consumer = openConsumer(bootstrapServers, topic + "-" + partition);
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
                ConsumerRecords<String, String> records = consumer.poll(POLL_TIMEOUT);
                for (ConsumerRecord<String, String> record : records.records(tp)) {
                    if (record.offset() >= end || messages.size() >= effectiveLimit) break;
                    messages.add(DLQMessage.from(record));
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
            throw translate(e, bootstrapServers);
        } finally {
            // ALWAYS close the consumer — no resource leaks
            consumer.close();
        }
    }

    private KafkaConsumer<String, String> openConsumer(String bootstrapServers, String clientId) {
        try {
            return kafkaConnector.createReadOnlyConsumer(bootstrapServers, clientId);
        } catch (KafkaException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Invalid bootstrap servers '" + bootstrapServers + "': " + cause.getMessage(), e);
        }
    }

    private List<PartitionInfo> requireTopic(KafkaConsumer<String, String> consumer, String topic) {
        List<PartitionInfo> infos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
        if (infos == null || infos.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Topic '" + topic + "' does not exist");
        }
        return infos;
    }

    private ResponseStatusException translate(KafkaException e, String bootstrapServers) {
        if (e instanceof org.apache.kafka.common.errors.TimeoutException) {
            return new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT,
                    "Timed out reaching Kafka at '" + bootstrapServers + "'. Check the address and that the broker is up.", e);
        }
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Kafka error: " + e.getMessage(), e);
    }

    public SseEmitter streamMessages(String bootstrapServers, String topic, int partition, long fromOffset) {
        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        AtomicBoolean isRunning = new AtomicBoolean(true);

        emitter.onCompletion(() -> isRunning.set(false));
        emitter.onTimeout(() -> isRunning.set(false));
        emitter.onError(e -> isRunning.set(false));

        new Thread(() -> {
            try (KafkaConsumer<String, String> consumer = kafkaConnector.createReadOnlyConsumer(
                    bootstrapServers, "stream-" + UUID.randomUUID().toString().substring(0, 8))) {
                
                kafkaConnector.assignAndSeek(consumer, topic, partition, fromOffset);
                emitter.send(SseEmitter.event().name("connected").data("{}"));
                
                while (isRunning.get()) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                    for (ConsumerRecord<String, String> record : records) {
                        if (!isRunning.get()) break;
                        try {
                            emitter.send(DLQMessage.from(record));
                        } catch (Exception e) {
                            isRunning.set(false);
                            emitter.completeWithError(e);
                            return;
                        }
                    }
                }
                emitter.complete();
            } catch (Exception e) {
                log.error("Error in SSE stream for topic {}: {}", topic, e.getMessage());
                emitter.completeWithError(e);
            }
        }).start();

        return emitter;
    }
}
