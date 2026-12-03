package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.codec.DecodedValue;
import com.dlqrevive.codec.ValueCodec;
import com.dlqrevive.config.LimitsProperties;
import com.dlqrevive.connector.KafkaConnector;
import com.dlqrevive.connector.KafkaErrors;
import com.dlqrevive.transform.JsonataEngine;
import com.dlqrevive.transform.TransformationException;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Background redrive over a whole topic, some partitions or an offset range — for DLQs too big
 * to select message by message.
 *
 * <p>Each message goes through exactly the same path as an interactive redrive
 * ({@link RedriveEngine#redriveOne}): claim in redrive_log → produce → mark DONE/FAILED. So a
 * cancelled, interrupted or failed job can simply be retried: messages already redriven are
 * skipped. The offset range is fixed when the job starts; messages that arrive later are not
 * included.
 */
@Service
public class RedriveJobService {

    private static final Logger log = LoggerFactory.getLogger(RedriveJobService.class);
    private static final Duration POLL = Duration.ofMillis(1000);
    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_EMPTY_POLLS = 10;
    private static final int MAX_ERRORS = 20;
    private static final int MAX_SAMPLES = 3;
    private static final int MAX_SAMPLE_CHARS = 2000;
    private static final long PROGRESS_EVERY_MS = 500;

    private final RedriveJobRepository repository;
    private final ClusterRegistry clusters;
    private final KafkaConnector kafkaConnector;
    private final SourceReader sourceReader;
    private final RedriveEngine redriveEngine;
    private final IdempotencyGuard idempotencyGuard;
    private final JsonataEngine jsonataEngine;
    private final AuditLogger auditLogger;
    private final LimitsProperties limits;
    private final ValueCodec codec;
    private final Executor executor;
    private final Map<UUID, AtomicBoolean> cancelFlags = new ConcurrentHashMap<>();

    @Autowired
    public RedriveJobService(RedriveJobRepository repository, ClusterRegistry clusters, KafkaConnector kafkaConnector,
                             SourceReader sourceReader, RedriveEngine redriveEngine, IdempotencyGuard idempotencyGuard,
                             JsonataEngine jsonataEngine, AuditLogger auditLogger, LimitsProperties limits,
                             ValueCodec codec) {
        this(repository, clusters, kafkaConnector, sourceReader, redriveEngine, idempotencyGuard, jsonataEngine,
                auditLogger, limits, codec, jobExecutor(limits.getJobThreads()));
    }

    /** Visible for tests: a direct executor runs the job inside submit(). */
    RedriveJobService(RedriveJobRepository repository, ClusterRegistry clusters, KafkaConnector kafkaConnector,
                      SourceReader sourceReader, RedriveEngine redriveEngine, IdempotencyGuard idempotencyGuard,
                      JsonataEngine jsonataEngine, AuditLogger auditLogger, LimitsProperties limits, ValueCodec codec,
                      Executor executor) {
        this.repository = repository;
        this.clusters = clusters;
        this.kafkaConnector = kafkaConnector;
        this.sourceReader = sourceReader;
        this.redriveEngine = redriveEngine;
        this.idempotencyGuard = idempotencyGuard;
        this.jsonataEngine = jsonataEngine;
        this.auditLogger = auditLogger;
        this.limits = limits;
        this.codec = codec;
        this.executor = executor;
    }

    private static ExecutorService jobExecutor(int threads) {
        AtomicInteger n = new AtomicInteger();
        return Executors.newFixedThreadPool(Math.max(1, threads), r -> {
            Thread t = new Thread(r, "redrive-job-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    /** Validates the request and queues the job. */
    public RedriveJob submit(RedriveJobRequest request, String user) {
        clusters.get(request.cluster()); // 404 for an unknown cluster
        if (request.fromOffset() != null && request.toOffset() != null && request.fromOffset() > request.toOffset()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "fromOffset must not be after toOffset");
        }
        requireValidExpression("expression", request.expression());
        requireValidExpression("filter", request.filter());

        UUID id = repository.insert(request, user);
        cancelFlags.put(id, new AtomicBoolean(false));
        log.info("Queued redrive job {} by {}: {} -> {}{}", id, user, request.sourceTopic(), request.targetTopic(),
                request.dryRun() ? " (dry run)" : "");
        executor.execute(() -> run(id, user));
        return get(id);
    }

    public RedriveJob get(UUID id) {
        return repository.find(id).orElseThrow(() ->
                new ResponseStatusException(HttpStatus.NOT_FOUND, "Redrive job " + id + " does not exist"));
    }

    public List<RedriveJob> list() {
        return repository.list(50);
    }

    public RedriveJob cancel(UUID id) {
        RedriveJob job = get(id);
        if (!job.status().isActive()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Job is already " + job.status());
        }
        AtomicBoolean flag = cancelFlags.get(id);
        if (flag != null) {
            flag.set(true);
        }
        repository.cancelQueued(id); // a running job notices the flag within a poll
        return get(id);
    }

    /** Runs the same job again. Messages already DONE for the target are skipped. */
    public RedriveJob retry(UUID id, String user) {
        RedriveJob job = get(id);
        if (job.status().isActive()) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Job is still " + job.status());
        }
        return submit(job.toRequest(), user);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void markAbandonedJobs() {
        int n = repository.markAbandonedInterrupted();
        if (n > 0) {
            log.warn("Marked {} redrive job(s) from a previous run as INTERRUPTED", n);
        }
    }

    @PreDestroy
    void shutdown() {
        cancelFlags.values().forEach(f -> f.set(true));
        if (executor instanceof ExecutorService service) {
            service.shutdownNow();
        }
    }

    // ---- execution ----------------------------------------------------------------------

    /** A problem that stops the whole job (as opposed to one message failing). */
    private static final class JobFailure extends RuntimeException {
        JobFailure(String message) {
            super(message);
        }
    }

    void run(UUID id, String user) {
        AtomicBoolean cancelled = cancelFlags.computeIfAbsent(id, k -> new AtomicBoolean(false));
        if (!repository.markRunning(id)) {
            cancelFlags.remove(id);
            return; // cancelled while queued
        }
        RedriveJob job = get(id);
        KafkaCluster cluster = clusters.get(job.cluster());
        RedriveJobRepository.Counters c = new RedriveJobRepository.Counters();
        List<RedriveError> errors = new ArrayList<>();
        List<Map<String, Object>> samples = new ArrayList<>();
        JobStatus end = JobStatus.COMPLETED;
        String fatal = null;

        try (KafkaConsumer<byte[], byte[]> consumer = kafkaConnector.createRawReadOnlyConsumer(cluster, "job-" + id);
             Producer<byte[], byte[]> producer = job.dryRun() ? null : kafkaConnector.createProducer(cluster)) {

            Map<String, String> topicIds = sourceReader.topicIds(cluster, Set.of(job.sourceTopic(), job.targetTopic()));
            if (!topicIds.containsKey(job.sourceTopic())) {
                throw new JobFailure("Source topic '" + job.sourceTopic() + "' does not exist");
            }
            if (!topicIds.containsKey(job.targetTopic())) {
                throw new JobFailure("Target topic '" + job.targetTopic() + "' does not exist. Create it first; "
                        + "DLQ Revive never creates topics.");
            }
            Map<TopicPartition, long[]> ranges = plan(consumer, job);
            c.total = ranges.values().stream().mapToLong(r -> r[1] - r[0]).sum();
            if (limits.getMaxMessagesPerJob() > 0 && c.total > limits.getMaxMessagesPerJob()) {
                throw new JobFailure("The job covers " + c.total + " messages, more than the limit of "
                        + limits.getMaxMessagesPerJob() + " (dlq-revive.limits.max-messages-per-job). "
                        + "Narrow the offset range or partitions.");
            }
            repository.progress(id, c);

            RedriveRequest request = RedriveRequest.builder()
                    .cluster(job.cluster())
                    .targetTopic(job.targetTopic())
                    .expression(job.expression())
                    .sessionId("job-" + id)
                    .build();
            String topicId = topicIds.get(job.sourceTopic());
            long lastFlush = System.currentTimeMillis();

            outer:
            for (Map.Entry<TopicPartition, long[]> range : ranges.entrySet()) {
                TopicPartition tp = range.getKey();
                long start = range.getValue()[0];
                long stop = range.getValue()[1];
                if (start >= stop) continue;
                consumer.assign(List.of(tp));
                consumer.seek(tp, start);
                int emptyPolls = 0;
                while (consumer.position(tp, METADATA_TIMEOUT) < stop) {
                    if (cancelled.get()) {
                        end = JobStatus.CANCELLED;
                        break outer;
                    }
                    ConsumerRecords<byte[], byte[]> records = consumer.poll(POLL);
                    if (records.isEmpty()) {
                        if (++emptyPolls >= MAX_EMPTY_POLLS) {
                            throw new JobFailure("No data returned from " + tp + " at offset "
                                    + consumer.position(tp, METADATA_TIMEOUT) + " for " + MAX_EMPTY_POLLS + "s");
                        }
                        continue;
                    }
                    emptyPolls = 0;
                    for (ConsumerRecord<byte[], byte[]> r : records.records(tp)) {
                        if (r.offset() >= stop) break;
                        if (cancelled.get()) {
                            end = JobStatus.CANCELLED;
                            break outer;
                        }
                        c.scanned++;
                        process(r, cluster, job, request, user, topicId, producer, c, errors, samples);
                    }
                    if (System.currentTimeMillis() - lastFlush >= PROGRESS_EVERY_MS) {
                        repository.progress(id, c);
                        lastFlush = System.currentTimeMillis();
                    }
                }
            }
        } catch (JobFailure e) {
            end = JobStatus.FAILED;
            fatal = e.getMessage();
        } catch (RuntimeException e) {
            end = cancelled.get() ? JobStatus.CANCELLED : JobStatus.FAILED;
            fatal = end == JobStatus.CANCELLED ? null : KafkaErrors.translate(e, cluster).getReason();
            if (fatal != null) {
                log.warn("Redrive job {} failed: {}", id, fatal, e);
            }
        } finally {
            cancelFlags.remove(id);
            repository.finish(id, end, fatal, c, errors, samples);
            audit(job, user, end, fatal, c);
        }
        log.info("Redrive job {} {}: scanned={}, produced={}, skipped={}, failed={}, filtered={}",
                id, end, c.scanned, c.produced, c.skipped, c.failed, c.filtered);
    }

    /** [start, stop) per partition, fixed now so the job has a definite end. */
    private Map<TopicPartition, long[]> plan(KafkaConsumer<byte[], byte[]> consumer, RedriveJob job) {
        List<PartitionInfo> infos = consumer.partitionsFor(job.sourceTopic(), METADATA_TIMEOUT);
        Set<Integer> existing = new TreeSet<>();
        infos.forEach(p -> existing.add(p.partition()));
        List<Integer> wanted = job.partitions() == null || job.partitions().isEmpty()
                ? new ArrayList<>(existing) : job.partitions();
        for (int p : wanted) {
            if (!existing.contains(p)) {
                throw new JobFailure("Partition " + p + " does not exist; topic '" + job.sourceTopic() + "' has "
                        + existing.size() + " partition(s)");
            }
        }
        List<TopicPartition> tps = wanted.stream().sorted().distinct()
                .map(p -> new TopicPartition(job.sourceTopic(), p)).toList();
        Map<TopicPartition, Long> begin = consumer.beginningOffsets(tps, METADATA_TIMEOUT);
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(tps, METADATA_TIMEOUT);

        Map<TopicPartition, long[]> ranges = new LinkedHashMap<>();
        for (TopicPartition tp : tps) {
            long start = Math.max(begin.get(tp), job.fromOffset() == null ? 0 : job.fromOffset());
            long stop = Math.min(endOffsets.get(tp), job.toOffset() == null ? Long.MAX_VALUE : job.toOffset() + 1);
            ranges.put(tp, new long[]{start, Math.max(start, stop)});
        }
        return ranges;
    }

    private void process(ConsumerRecord<byte[], byte[]> r, KafkaCluster cluster, RedriveJob job,
                         RedriveRequest request, String user, String topicId, Producer<byte[], byte[]> producer,
                         RedriveJobRepository.Counters c, List<RedriveError> errors,
                         List<Map<String, Object>> samples) {
        RedriveMessage msg = RedriveMessage.builder().topic(r.topic()).partition(r.partition()).offset(r.offset()).build();
        DecodedValue decoded = codec.decode(cluster, r.value());
        String text = decoded.transformable() ? decoded.text() : null;

        if (job.filter() != null) {
            try {
                if (text == null || !jsonataEngine.matches(text, job.filter())) {
                    c.filtered++;
                    return;
                }
            } catch (TransformationException e) {
                fail(c, errors, msg, e.getMessage());
                return;
            }
        }

        if (job.dryRun()) {
            // Same decode → transform → encode as a real run, so schema mismatches show up here.
            String before = decoded.text();
            String after = before;
            if (job.expression() != null) {
                try {
                    ValueCodec.Transformed t = redriveEngine.transform(request, r.value());
                    before = t.before();
                    after = t.after();
                } catch (ValueCodec.CodecException e) {
                    fail(c, errors, msg, e.getMessage());
                    return;
                } catch (Exception e) {
                    fail(c, errors, msg, "Transform failed: " + e.getMessage());
                    return;
                }
            }
            RedriveKey key = new RedriveKey(r.topic(), topicId, r.partition(), r.offset(), job.targetTopic());
            if (idempotencyGuard.isDone(key)) {
                c.skipped++;
            } else {
                c.produced++;
                if (samples.size() < MAX_SAMPLES) {
                    Map<String, Object> sample = new LinkedHashMap<>();
                    sample.put("partition", r.partition());
                    sample.put("offset", r.offset());
                    sample.put("format", decoded.format().name());
                    sample.put("before", truncate(before));
                    sample.put("after", truncate(after));
                    samples.add(sample);
                }
            }
            return;
        }

        List<Header> headers = new ArrayList<>();
        r.headers().forEach(headers::add);
        RedriveEngine.Result result = redriveEngine.redriveOne(producer, request, user, msg, topicId,
                new SourceRecord(r.key(), r.value(), headers));
        switch (result.outcome()) {
            case PRODUCED -> c.produced++;
            case SKIPPED -> c.skipped++;
            case FAILED -> fail(c, errors, msg, result.reason());
        }
    }

    private static void fail(RedriveJobRepository.Counters c, List<RedriveError> errors, RedriveMessage msg,
                             String reason) {
        c.failed++;
        if (errors.size() < MAX_ERRORS) {
            errors.add(new RedriveError(msg.getTopic(), msg.getPartition(), msg.getOffset(), reason));
        }
    }

    private static String truncate(String s) {
        return s == null || s.length() <= MAX_SAMPLE_CHARS ? s : s.substring(0, MAX_SAMPLE_CHARS) + "…";
    }

    private void requireValidExpression(String field, String expression) {
        if (expression != null && !expression.isBlank() && !jsonataEngine.validate(expression)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, field + ": not a valid JSONata expression");
        }
    }

    private void audit(RedriveJob job, String user, JobStatus end, String fatal, RedriveJobRepository.Counters c) {
        StringBuilder detail = new StringBuilder("job ").append(job.id()).append(" ").append(end)
                .append(": from ").append(job.sourceTopic());
        if (job.partitions() != null) detail.append(" partitions ").append(job.partitions());
        if (job.fromOffset() != null || job.toOffset() != null) {
            detail.append(" offsets ").append(job.fromOffset() == null ? "earliest" : job.fromOffset())
                    .append("..").append(job.toOffset() == null ? "end" : job.toOffset());
        }
        if (job.filter() != null) detail.append("; filter: ").append(job.filter());
        if (job.expression() != null) detail.append("; expression: ").append(job.expression());
        if (c.filtered > 0) detail.append("; filtered out: ").append(c.filtered);
        if (fatal != null) detail.append("; error: ").append(fatal);
        auditLogger.logJob(job.dryRun() ? AuditLogger.Action.DRY_RUN : AuditLogger.Action.REDRIVE_JOB, user,
                job.cluster(), job.targetTopic(), c.total, c.produced, c.skipped, c.failed, "job-" + job.id(),
                detail.toString());
    }
}
