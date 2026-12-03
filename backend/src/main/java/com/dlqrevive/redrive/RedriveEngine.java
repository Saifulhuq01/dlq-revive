package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.codec.ValueCodec;
import com.dlqrevive.config.LimitsProperties;
import com.dlqrevive.connector.KafkaConnector;
import com.dlqrevive.connector.KafkaErrors;
import com.dlqrevive.transform.JsonataEngine;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * RedriveEngine — Replays (optionally transformed) DLQ messages to a target topic.
 *
 * <p>The client only sends message coordinates. The engine re-reads each original record from
 * Kafka, so the key, headers and (when no transform is given) the value are republished
 * byte-for-byte — including binary formats like Avro — and nothing client-supplied is produced.
 *
 * <p>Per message: re-read → transform → claim in redrive_log → produce and wait for the ack →
 * mark DONE (or FAILED so it can be retried). There is deliberately NO transaction around the
 * batch: each claim is committed immediately, so a crash mid-batch never "forgets" messages
 * that were already produced. See {@link IdempotencyGuard} for the delivery semantics.
 *
 * <p>A request may hold at most {@code dlq-revive.limits.max-messages-per-request} messages
 * (default 1000); bigger redrives run as background jobs ({@link RedriveJobService}).
 */
@Service
public class RedriveEngine {

    private static final Logger log = LoggerFactory.getLogger(RedriveEngine.class);
    private static final int MAX_REPORTED_ERRORS = 20;

    /** Header on every redriven record: "{sourceTopic}/{partition}/{offset}". Use it to de-duplicate downstream. */
    public static final String ORIGIN_HEADER = "dlq-revive-origin";

    /**
     * Headers that describe the DLQ failure itself (Spring Kafka DLT, Kafka Connect DLQ).
     * They are dropped on redrive; every other original header (__TypeId__, trace IDs, ...) is kept.
     */
    static final List<String> STRIPPED_HEADER_PREFIXES = List.of("kafka_dlt-", "__connect.errors.");

    /** Upper bound for one produce, slightly above the producer's delivery.timeout.ms. */
    private static final long SEND_TIMEOUT_SECONDS = 35;

    enum Outcome { PRODUCED, SKIPPED, FAILED }

    record Result(Outcome outcome, String reason) {
        static Result produced() { return new Result(Outcome.PRODUCED, null); }
        static Result skipped(String reason) { return new Result(Outcome.SKIPPED, reason); }
        static Result failed(String reason) { return new Result(Outcome.FAILED, reason); }
    }

    private final IdempotencyGuard idempotencyGuard;
    private final JsonataEngine jsonataEngine;
    private final AuditLogger auditLogger;
    private final SourceReader sourceReader;
    private final ClusterRegistry clusters;
    private final LimitsProperties limits;
    private final ValueCodec codec;
    private final Function<KafkaCluster, Producer<byte[], byte[]>> producerFactory;

    @Autowired
    public RedriveEngine(IdempotencyGuard idempotencyGuard, JsonataEngine jsonataEngine, AuditLogger auditLogger,
                         SourceReader sourceReader, ClusterRegistry clusters, LimitsProperties limits,
                         ValueCodec codec, KafkaConnector kafkaConnector) {
        this(idempotencyGuard, jsonataEngine, auditLogger, sourceReader, clusters, limits, codec,
                kafkaConnector::createProducer);
    }

    /** Visible for tests: lets a test supply a mock producer. */
    RedriveEngine(IdempotencyGuard idempotencyGuard, JsonataEngine jsonataEngine, AuditLogger auditLogger,
                  SourceReader sourceReader, ClusterRegistry clusters, LimitsProperties limits, ValueCodec codec,
                  Function<KafkaCluster, Producer<byte[], byte[]>> producerFactory) {
        this.idempotencyGuard = idempotencyGuard;
        this.jsonataEngine = jsonataEngine;
        this.auditLogger = auditLogger;
        this.sourceReader = sourceReader;
        this.clusters = clusters;
        this.limits = limits;
        this.codec = codec;
        this.producerFactory = producerFactory;
    }

    /**
     * Executes a redrive session: transforms and produces messages to the target topic.
     *
     * @param request message coordinates, target topic and optional JSONata expression
     * @param user    the authenticated user (recorded in redrive_log and the audit trail)
     * @return summary of the redrive operation
     */
    public RedriveSummary executeRedrive(RedriveRequest request, String user) {
        enforceLimit(request);
        KafkaCluster cluster = clusters.get(request.getCluster());
        ensureSessionId(request);
        Tally tally = new Tally();
        String error = null;
        try (Producer<byte[], byte[]> producer = producerFactory.apply(cluster)) {
            runBatch(producer, cluster, request, user, request.getMessages(), tally::add, () -> true);
        } catch (RuntimeException e) {
            ResponseStatusException translated = KafkaErrors.translate(e, cluster);
            error = translated.getReason();
            throw translated;
        } finally {
            audit(user, cluster, request, tally, error);
        }

        RedriveSummary summary = tally.summary(request);
        log.info("Redrive complete: {}", summary);
        return summary;
    }

    public SseEmitter executeRedriveStream(RedriveRequest request, String user) {
        enforceLimit(request);
        KafkaCluster cluster = clusters.get(request.getCluster());
        ensureSessionId(request);

        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        AtomicBoolean isRunning = new AtomicBoolean(true);

        emitter.onCompletion(() -> isRunning.set(false));
        emitter.onTimeout(() -> isRunning.set(false));
        emitter.onError(e -> isRunning.set(false));

        new Thread(() -> {
            Tally tally = new Tally();
            String fatal = null;
            try (Producer<byte[], byte[]> producer = producerFactory.apply(cluster)) {
                runBatch(producer, cluster, request, user, request.getMessages(), (msg, result) -> {
                    tally.add(msg, result);
                    try {
                        emitter.send(SseEmitter.event().name("progress").data(new RedriveProgressEvent(
                                tally.produced, tally.skipped, tally.failed, result.outcome().name(),
                                msg.getOffset(), result.reason())));
                    } catch (Exception e) {
                        isRunning.set(false); // client went away; per-message state is already persisted
                    }
                }, isRunning::get);
            } catch (RuntimeException e) {
                fatal = KafkaErrors.translate(e, cluster).getReason();
                log.warn("Redrive stream aborted: {}", fatal);
            } finally {
                audit(user, cluster, request, tally, fatal);
            }

            try {
                if (fatal != null) {
                    emitter.send(SseEmitter.event().name("error").data(Map.of("message", fatal)));
                }
                emitter.send(SseEmitter.event().name("complete").data(tally.summary(request)));
                emitter.complete();
            } catch (Exception e) {
                emitter.completeWithError(e);
            }
        }, "redrive-stream").start();

        return emitter;
    }

    /**
     * Redrives a batch: one metadata lookup and one fetch for all messages, then each message
     * individually. Reports every message's result to {@code onResult}; stops early if
     * {@code keepGoing} turns false. A missing target topic (404) and Kafka connectivity errors
     * propagate to the caller before anything is produced.
     */
    void runBatch(Producer<byte[], byte[]> producer, KafkaCluster cluster, RedriveRequest request, String user,
                  List<RedriveMessage> messages, BiConsumer<RedriveMessage, Result> onResult,
                  BooleanSupplier keepGoing) {
        Set<String> topics = messages.stream().map(RedriveMessage::getTopic).collect(Collectors.toCollection(HashSet::new));
        topics.add(request.getTargetTopic());
        Map<String, String> topicIds = sourceReader.topicIds(cluster, topics);
        if (!topicIds.containsKey(request.getTargetTopic())) {
            // Never let a typo create a topic (brokers with auto.create.topics.enable would).
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Target topic '" + request.getTargetTopic()
                    + "' does not exist. Create it first; DLQ Revive never creates topics.");
        }
        Map<RedriveMessage, SourceRecord> records = sourceReader.fetch(cluster,
                messages.stream().filter(m -> topicIds.containsKey(m.getTopic())).toList());

        for (RedriveMessage msg : messages) {
            if (!keepGoing.getAsBoolean()) break;
            onResult.accept(msg, redriveOne(producer, request, user, msg, topicIds.get(msg.getTopic()),
                    records.get(msg)));
        }
    }

    /**
     * Redrives a single message. Never throws: every failure becomes {@link Outcome#FAILED}
     * and, if the message was claimed, its claim is released for a later retry.
     */
    Result redriveOne(Producer<byte[], byte[]> producer, RedriveRequest request, String user, RedriveMessage msg,
                      String topicId, SourceRecord source) {
        String where = msg.getTopic() + ":" + msg.getPartition() + ":" + msg.getOffset();
        if (topicId == null) {
            return Result.failed("Source topic '" + msg.getTopic() + "' does not exist");
        }
        if (source == null) {
            return Result.failed("No message at " + where + " (deleted by retention/compaction or never existed)");
        }

        // 1. Transform first — a bad expression must not claim anything. The value is decoded
        //    (Avro / JSON Schema / text), transformed, and encoded back into the same format.
        byte[] value = source.value();
        if (request.getExpression() != null && !request.getExpression().isBlank()) {
            try {
                value = transform(request, value).bytes();
            } catch (ValueCodec.CodecException e) {
                return Result.failed(e.getMessage());
            } catch (Exception e) {
                log.warn("Transform failed for {}: {}", where, e.getMessage());
                return Result.failed("Transform failed: " + e.getMessage());
            }
        }

        // 2. Claim — committed immediately, safe under concurrent redrives.
        RedriveKey key = new RedriveKey(msg.getTopic(), topicId, msg.getPartition(), msg.getOffset(),
                request.getTargetTopic());
        IdempotencyGuard.ClaimResult claim;
        try {
            claim = idempotencyGuard.claim(key, user);
        } catch (Exception e) {
            log.error("Could not claim {} for redrive: {}", key, e.getMessage());
            return Result.failed("Could not record redrive state: " + e.getMessage());
        }
        if (claim != IdempotencyGuard.ClaimResult.CLAIMED) {
            log.info("Skipping {} ({})", key, claim);
            return Result.skipped(claim == IdempotencyGuard.ClaimResult.ALREADY_DONE
                    ? "Already redriven to " + request.getTargetTopic()
                    : "Another redrive is processing this message");
        }

        // 3. Produce (original key + headers) and wait for the broker ack.
        try {
            producer.send(new ProducerRecord<>(request.getTargetTopic(), null, source.key(), value,
                    redriveHeaders(source.headers(), msg))).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String reason = e instanceof ExecutionException && e.getCause() != null
                    ? e.getCause().toString() : e.toString();
            log.error("Failed to redrive {}: {}", key, reason);
            releaseClaim(key, reason);
            return Result.failed("Produce failed: " + reason);
        }

        // 4. Record success. If this update fails, the row stays PENDING and becomes
        //    retryable after the stale window (at-least-once; the origin header dedupes).
        try {
            idempotencyGuard.markDone(key);
        } catch (Exception e) {
            log.error("Produced {} but could not mark it DONE: {}", key, e.getMessage());
        }
        return Result.produced();
    }

    /** Original headers minus DLQ-failure metadata, plus the origin header. */
    static List<Header> redriveHeaders(List<Header> original, RedriveMessage msg) {
        List<Header> headers = new ArrayList<>();
        for (Header h : original) {
            boolean stripped = h.key().equals(ORIGIN_HEADER)
                    || STRIPPED_HEADER_PREFIXES.stream().anyMatch(h.key()::startsWith);
            if (!stripped) {
                headers.add(h);
            }
        }
        String origin = msg.getTopic() + "/" + msg.getPartition() + "/" + msg.getOffset();
        headers.add(new RecordHeader(ORIGIN_HEADER, origin.getBytes(StandardCharsets.UTF_8)));
        return headers;
    }

    private void releaseClaim(RedriveKey key, String reason) {
        try {
            idempotencyGuard.markFailed(key, reason);
        } catch (Exception e) {
            log.error("Could not release claim for {} (retryable after stale window): {}", key, e.getMessage());
        }
    }

    private static void ensureSessionId(RedriveRequest request) {
        if (request.getSessionId() == null || request.getSessionId().isBlank()) {
            request.setSessionId("redrive-" + UUID.randomUUID());
        }
    }

    private void audit(String user, KafkaCluster cluster, RedriveRequest request, Tally tally, String error) {
        String sources = request.getMessages().stream().map(RedriveMessage::getTopic).distinct().sorted()
                .collect(Collectors.joining(", "));
        StringBuilder detail = new StringBuilder("from ").append(sources);
        if (request.getExpression() != null && !request.getExpression().isBlank()) {
            detail.append("; expression: ").append(request.getExpression());
        }
        if (error != null) {
            detail.append("; aborted: ").append(error);
        }
        auditLogger.logRedrive(user, cluster.name(), request.getTargetTopic(), request.getMessages().size(),
                tally.produced, tally.skipped, tally.failed, request.getSessionId(), detail.toString());
    }

    /** Decode → JSONata → encode, in the value's own format. Shared with dry runs. */
    ValueCodec.Transformed transform(RedriveRequest request, byte[] value) {
        KafkaCluster cluster = clusters.get(request.getCluster());
        return codec.transform(cluster, value, text -> jsonataEngine.transform(text, request.getExpression()));
    }

    private void enforceLimit(RedriveRequest request) {
        int max = limits.getMaxMessagesPerRequest();
        if (max > 0 && request.getMessages().size() > max) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    request.getMessages().size() + " messages in one request; the limit is " + max +
                    " (dlq-revive.limits.max-messages-per-request). Use a redrive job (POST /dlq/jobs) " +
                    "for a whole partition or offset range.");
        }
    }

    /** Running counts plus the first few failure reasons. */
    static final class Tally {
        int produced;
        int skipped;
        int failed;
        final List<RedriveError> errors = new ArrayList<>();

        void add(RedriveMessage msg, Result result) {
            switch (result.outcome()) {
                case PRODUCED -> produced++;
                case SKIPPED -> skipped++;
                case FAILED -> {
                    failed++;
                    if (errors.size() < MAX_REPORTED_ERRORS) {
                        errors.add(new RedriveError(msg.getTopic(), msg.getPartition(), msg.getOffset(),
                                result.reason()));
                    }
                }
            }
        }

        RedriveSummary summary(RedriveRequest request) {
            return RedriveSummary.builder()
                    .produced(produced)
                    .skipped(skipped)
                    .failed(failed)
                    .targetTopic(request.getTargetTopic())
                    .sessionId(request.getSessionId())
                    .errors(List.copyOf(errors))
                    .build();
        }
    }

    public record RedriveProgressEvent(int produced, int skipped, int failed, String status, long offset,
                                       String reason) {}
}
