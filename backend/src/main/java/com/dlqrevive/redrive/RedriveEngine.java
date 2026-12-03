package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.connector.KafkaErrors;
import com.dlqrevive.transform.JsonataEngine;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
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
 * <p>FREE TIER: max 100 messages per redrive request. Enforced here, not in the controller.
 */
@Service
public class RedriveEngine {

    private static final Logger log = LoggerFactory.getLogger(RedriveEngine.class);
    private static final int FREE_TIER_MAX_MESSAGES = 100;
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
    private final Function<String, Producer<byte[], byte[]>> producerFactory;

    @Autowired
    public RedriveEngine(IdempotencyGuard idempotencyGuard, JsonataEngine jsonataEngine,
                         AuditLogger auditLogger, SourceReader sourceReader) {
        this(idempotencyGuard, jsonataEngine, auditLogger, sourceReader, RedriveEngine::createProducer);
    }

    /** Visible for tests: lets a test supply a mock producer. */
    RedriveEngine(IdempotencyGuard idempotencyGuard, JsonataEngine jsonataEngine, AuditLogger auditLogger,
                  SourceReader sourceReader, Function<String, Producer<byte[], byte[]>> producerFactory) {
        this.idempotencyGuard = idempotencyGuard;
        this.jsonataEngine = jsonataEngine;
        this.auditLogger = auditLogger;
        this.sourceReader = sourceReader;
        this.producerFactory = producerFactory;
    }

    /**
     * Executes a redrive session: transforms and produces messages to the target topic.
     *
     * @param request message coordinates, target topic and optional JSONata expression
     * @return summary of the redrive operation
     */
    public RedriveSummary executeRedrive(RedriveRequest request) {
        enforceFreeTier(request);
        Tally tally = new Tally();
        try (Producer<byte[], byte[]> producer = producerFactory.apply(request.getBootstrapServers())) {
            runBatch(producer, request, request.getMessages(), tally::add, () -> true);
        } catch (RuntimeException e) {
            throw KafkaErrors.translate(e, request.getBootstrapServers());
        } finally {
            auditLogger.logRedrive(request.getTargetTopic(), tally.produced, tally.skipped, tally.failed,
                    request.getUser(), request.getSessionId());
        }

        RedriveSummary summary = tally.summary(request);
        log.info("Redrive complete: {}", summary);
        return summary;
    }

    public SseEmitter executeRedriveStream(RedriveRequest request) {
        enforceFreeTier(request);

        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        AtomicBoolean isRunning = new AtomicBoolean(true);

        emitter.onCompletion(() -> isRunning.set(false));
        emitter.onTimeout(() -> isRunning.set(false));
        emitter.onError(e -> isRunning.set(false));

        new Thread(() -> {
            Tally tally = new Tally();
            String fatal = null;
            try (Producer<byte[], byte[]> producer = producerFactory.apply(request.getBootstrapServers())) {
                runBatch(producer, request, request.getMessages(), (msg, result) -> {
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
                fatal = KafkaErrors.translate(e, request.getBootstrapServers()).getReason();
                log.warn("Redrive stream aborted: {}", fatal);
            } finally {
                auditLogger.logRedrive(request.getTargetTopic(), tally.produced, tally.skipped, tally.failed,
                        request.getUser(), request.getSessionId());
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
    void runBatch(Producer<byte[], byte[]> producer, RedriveRequest request, List<RedriveMessage> messages,
                  BiConsumer<RedriveMessage, Result> onResult, BooleanSupplier keepGoing) {
        String bootstrap = request.getBootstrapServers();
        Set<String> topics = messages.stream().map(RedriveMessage::getTopic).collect(Collectors.toCollection(HashSet::new));
        topics.add(request.getTargetTopic());
        Map<String, String> topicIds = sourceReader.topicIds(bootstrap, topics);
        if (!topicIds.containsKey(request.getTargetTopic())) {
            // Never let a typo create a topic (brokers with auto.create.topics.enable would).
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Target topic '" + request.getTargetTopic()
                    + "' does not exist. Create it first; DLQ Revive never creates topics.");
        }
        Map<RedriveMessage, SourceRecord> records = sourceReader.fetch(bootstrap,
                messages.stream().filter(m -> topicIds.containsKey(m.getTopic())).toList());

        for (RedriveMessage msg : messages) {
            if (!keepGoing.getAsBoolean()) break;
            onResult.accept(msg, redriveOne(producer, request, msg, topicIds.get(msg.getTopic()), records.get(msg)));
        }
    }

    /**
     * Redrives a single message. Never throws: every failure becomes {@link Outcome#FAILED}
     * and, if the message was claimed, its claim is released for a later retry.
     */
    Result redriveOne(Producer<byte[], byte[]> producer, RedriveRequest request, RedriveMessage msg,
                      String topicId, SourceRecord source) {
        String where = msg.getTopic() + ":" + msg.getPartition() + ":" + msg.getOffset();
        if (topicId == null) {
            return Result.failed("Source topic '" + msg.getTopic() + "' does not exist");
        }
        if (source == null) {
            return Result.failed("No message at " + where + " (deleted by retention/compaction or never existed)");
        }

        // 1. Transform first — a bad expression must not claim anything.
        byte[] value = source.value();
        if (request.getExpression() != null && !request.getExpression().isBlank()) {
            if (value == null) {
                return Result.failed("Message is a tombstone (null value); nothing to transform");
            }
            try {
                value = jsonataEngine.transform(new String(value, StandardCharsets.UTF_8), request.getExpression())
                        .getBytes(StandardCharsets.UTF_8);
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
            claim = idempotencyGuard.claim(key, request.getUser());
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

    private void enforceFreeTier(RedriveRequest request) {
        if (request.getMessages().size() > FREE_TIER_MAX_MESSAGES) {
            throw new ResponseStatusException(HttpStatus.PAYMENT_REQUIRED,
                    "Free tier limit: max " + FREE_TIER_MAX_MESSAGES + " messages per redrive session. " +
                    "Upgrade to Team tier for unlimited bulk redrive. → https://dlqrevive.com/pricing");
        }
    }

    private static Producer<byte[], byte[]> createProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // Strongest durability
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        // Bounded failure time so an unreachable cluster fails fast instead of hanging the request.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        return new KafkaProducer<>(props);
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
