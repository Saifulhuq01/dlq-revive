package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.transform.JsonataEngine;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * RedriveEngine — Replays (optionally transformed) DLQ messages to a target topic.
 *
 * <p>Per message: transform → claim in redrive_log → produce and wait for the ack →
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

    /** Header on every redriven record: "{sourceTopic}/{partition}/{offset}". Use it to de-duplicate downstream. */
    public static final String ORIGIN_HEADER = "dlq-revive-origin";

    /** Upper bound for one produce, slightly above the producer's delivery.timeout.ms. */
    private static final long SEND_TIMEOUT_SECONDS = 35;

    enum Outcome { PRODUCED, SKIPPED, FAILED }

    private final IdempotencyGuard idempotencyGuard;
    private final JsonataEngine jsonataEngine;
    private final AuditLogger auditLogger;
    private final Function<String, Producer<String, String>> producerFactory;

    @Autowired
    public RedriveEngine(IdempotencyGuard idempotencyGuard, JsonataEngine jsonataEngine,
                         AuditLogger auditLogger) {
        this(idempotencyGuard, jsonataEngine, auditLogger, RedriveEngine::createProducer);
    }

    /** Visible for tests: lets a test supply a MockProducer. */
    RedriveEngine(IdempotencyGuard idempotencyGuard, JsonataEngine jsonataEngine,
                  AuditLogger auditLogger, Function<String, Producer<String, String>> producerFactory) {
        this.idempotencyGuard = idempotencyGuard;
        this.jsonataEngine = jsonataEngine;
        this.auditLogger = auditLogger;
        this.producerFactory = producerFactory;
    }

    /**
     * Executes a redrive session: transforms and produces messages to the target topic.
     *
     * @param request source messages, target topic and optional JSONata expression
     * @return summary of the redrive operation
     */
    public RedriveSummary executeRedrive(RedriveRequest request) {
        enforceFreeTier(request);

        int produced = 0;
        int skipped = 0;
        int failed = 0;

        try (Producer<String, String> producer = producerFactory.apply(request.getBootstrapServers())) {
            for (RedriveMessage msg : request.getMessages()) {
                switch (redriveOne(producer, request, msg)) {
                    case PRODUCED -> produced++;
                    case SKIPPED -> skipped++;
                    case FAILED -> failed++;
                }
            }
        }

        auditLogger.logRedrive(request.getTargetTopic(), produced, skipped, failed,
                request.getUser(), request.getSessionId());

        RedriveSummary summary = buildSummary(request, produced, skipped, failed);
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
            int produced = 0;
            int skipped = 0;
            int failed = 0;

            try (Producer<String, String> producer = producerFactory.apply(request.getBootstrapServers())) {
                for (RedriveMessage msg : request.getMessages()) {
                    if (!isRunning.get()) break;

                    Outcome outcome = redriveOne(producer, request, msg);
                    switch (outcome) {
                        case PRODUCED -> produced++;
                        case SKIPPED -> skipped++;
                        case FAILED -> failed++;
                    }
                    emitProgress(emitter, produced, skipped, failed, outcome.name(), msg);
                }
            } catch (Exception e) {
                // Most likely the client disconnected mid-stream; per-message state is already
                // persisted, so nothing is lost — the remaining messages simply weren't attempted.
                log.warn("Redrive stream interrupted: {}", e.getMessage());
            }

            auditLogger.logRedrive(request.getTargetTopic(), produced, skipped, failed,
                    request.getUser(), request.getSessionId());

            try {
                emitter.send(SseEmitter.event().name("complete")
                        .data(buildSummary(request, produced, skipped, failed)));
                emitter.complete();
            } catch (Exception e) {
                emitter.completeWithError(e);
            }
        }).start();

        return emitter;
    }

    /**
     * Redrives a single message. Never throws: every failure becomes {@link Outcome#FAILED}
     * and, if the message was claimed, its claim is released for a later retry.
     */
    Outcome redriveOne(Producer<String, String> producer, RedriveRequest request, RedriveMessage msg) {
        String target = request.getTargetTopic();

        // 1. Transform first — a bad expression must not claim anything.
        String value;
        try {
            value = msg.getValue();
            if (request.getExpression() != null && !request.getExpression().isBlank()) {
                value = jsonataEngine.transform(msg.getValue(), request.getExpression());
            }
        } catch (Exception e) {
            log.warn("Transform failed for {}:{}:{}: {}",
                    msg.getTopic(), msg.getPartition(), msg.getOffset(), e.getMessage());
            return Outcome.FAILED;
        }

        // 2. Claim — committed immediately, safe under concurrent redrives.
        IdempotencyGuard.ClaimResult claim;
        try {
            claim = idempotencyGuard.claim(msg.getTopic(), msg.getPartition(), msg.getOffset(),
                    target, request.getUser());
        } catch (Exception e) {
            log.error("Could not claim {}:{}:{} for redrive: {}",
                    msg.getTopic(), msg.getPartition(), msg.getOffset(), e.getMessage());
            return Outcome.FAILED;
        }
        if (claim != IdempotencyGuard.ClaimResult.CLAIMED) {
            log.info("Skipping {}:{}:{} -> {} ({})",
                    msg.getTopic(), msg.getPartition(), msg.getOffset(), target, claim);
            return Outcome.SKIPPED;
        }

        // 3. Produce and wait for the broker ack.
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(target, msg.getKey(), value);
            String origin = msg.getTopic() + "/" + msg.getPartition() + "/" + msg.getOffset();
            record.headers().add(ORIGIN_HEADER, origin.getBytes(StandardCharsets.UTF_8));
            producer.send(record).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            String reason = e instanceof ExecutionException && e.getCause() != null
                    ? e.getCause().toString() : e.toString();
            log.error("Failed to redrive {}:{}:{} -> {}: {}",
                    msg.getTopic(), msg.getPartition(), msg.getOffset(), target, reason);
            releaseClaim(msg, target, reason);
            return Outcome.FAILED;
        }

        // 4. Record success. If this update fails, the row stays PENDING and becomes
        //    retryable after the stale window (at-least-once; the origin header dedupes).
        try {
            idempotencyGuard.markDone(msg.getTopic(), msg.getPartition(), msg.getOffset(), target);
        } catch (Exception e) {
            log.error("Produced {}:{}:{} -> {} but could not mark it DONE: {}",
                    msg.getTopic(), msg.getPartition(), msg.getOffset(), target, e.getMessage());
        }
        return Outcome.PRODUCED;
    }

    private void releaseClaim(RedriveMessage msg, String target, String reason) {
        try {
            idempotencyGuard.markFailed(msg.getTopic(), msg.getPartition(), msg.getOffset(), target, reason);
        } catch (Exception e) {
            log.error("Could not release claim for {}:{}:{} -> {} (retryable after stale window): {}",
                    msg.getTopic(), msg.getPartition(), msg.getOffset(), target, e.getMessage());
        }
    }

    private void enforceFreeTier(RedriveRequest request) {
        if (request.getMessages().size() > FREE_TIER_MAX_MESSAGES) {
            throw new ResponseStatusException(HttpStatus.PAYMENT_REQUIRED,
                    "Free tier limit: max " + FREE_TIER_MAX_MESSAGES + " messages per redrive session. " +
                    "Upgrade to Team tier for unlimited bulk redrive. → https://dlqrevive.com/pricing");
        }
    }

    private static RedriveSummary buildSummary(RedriveRequest request, int produced, int skipped, int failed) {
        return RedriveSummary.builder()
                .produced(produced)
                .skipped(skipped)
                .failed(failed)
                .targetTopic(request.getTargetTopic())
                .sessionId(request.getSessionId())
                .build();
    }

    private static Producer<String, String> createProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all"); // Strongest durability
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        // Bounded failure time so an unreachable cluster fails fast instead of hanging the request.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "15000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "30000");
        return new KafkaProducer<>(props);
    }

    private void emitProgress(SseEmitter emitter, int produced, int skipped, int failed,
                              String status, RedriveMessage msg) throws Exception {
        RedriveProgressEvent event = new RedriveProgressEvent(produced, skipped, failed, status, msg.getOffset());
        emitter.send(SseEmitter.event().name("progress").data(event));
    }

    public record RedriveProgressEvent(int produced, int skipped, int failed, String status, long offset) {}
}
