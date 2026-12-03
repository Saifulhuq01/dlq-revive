package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.codec.ValueCodec;
import com.dlqrevive.config.LimitsProperties;
import com.dlqrevive.connector.KafkaConnector;
import com.dlqrevive.transform.JsonataEngine;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Redrive jobs end to end: a real broker (embedded) and a real PostgreSQL (Testcontainers),
 * run on the calling thread so each test sees the finished job.
 */
@Testcontainers(disabledWithoutDocker = true)
@EmbeddedKafka(partitions = 1, brokerProperties = {"listeners=PLAINTEXT://localhost:0", "auto.create.topics.enable=false"})
class RedriveJobServiceTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:15-alpine");

    private String brokers;
    private JdbcTemplate jdbc;
    private LimitsProperties limits;
    private final List<Runnable> queued = new ArrayList<>();
    private Executor executor;
    private RedriveJobService service;

    @BeforeEach
    void setUp(EmbeddedKafkaBroker kafka) {
        brokers = kafka.getBrokersAsString();
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setUrl(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        jdbc = new JdbcTemplate(ds);
        jdbc.execute("DROP SCHEMA public CASCADE");
        jdbc.execute("CREATE SCHEMA public");
        Flyway.configure().dataSource(ds).baselineOnMigrate(true).baselineVersion("0").load().migrate();

        limits = new LimitsProperties();
        executor = Runnable::run;
        service = newService(r -> executor.execute(r));
    }

    private RedriveJobService newService(Executor exec) {
        ClusterRegistry clusters = ClusterRegistry.of(new KafkaCluster("local", brokers, null));
        KafkaConnector connector = new KafkaConnector();
        KafkaSourceReader reader = new KafkaSourceReader(connector);
        IdempotencyGuard guard = new IdempotencyGuard(jdbc);
        JsonataEngine jsonata = new JsonataEngine();
        AuditLogger audit = new AuditLogger(jdbc);
        ValueCodec codec = com.dlqrevive.codec.TestCodecs.noRegistry();
        RedriveEngine engine = new RedriveEngine(guard, jsonata, audit, reader, clusters, limits, codec, connector);
        ObjectMapper json = new ObjectMapper().registerModule(new JavaTimeModule());
        return new RedriveJobService(new RedriveJobRepository(jdbc, json), clusters, connector, reader, engine,
                guard, jsonata, audit, limits, codec, exec);
    }

    private String topic(int partitions) throws Exception {
        String name = "t-" + UUID.randomUUID();
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers))) {
            admin.createTopics(List.of(new NewTopic(name, partitions, (short) 1))).all().get();
        }
        return name;
    }

    /** Writes {"n": i, "status": "ok"|"bad"} — even n are "bad". */
    private void publish(String topic, int partition, int count) throws Exception {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            for (int i = 0; i < count; i++) {
                String value = "{\"n\":" + i + ",\"status\":\"" + (i % 2 == 0 ? "bad" : "ok") + "\"}";
                producer.send(new ProducerRecord<>(topic, partition, ("k" + i).getBytes(StandardCharsets.UTF_8),
                        value.getBytes(StandardCharsets.UTF_8))).get();
            }
        }
    }

    private List<String> readAll(String topic) {
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConnector()
                .createRawReadOnlyConsumer(new KafkaCluster("local", brokers, null), "test")) {
            List<TopicPartition> tps = c.partitionsFor(topic).stream()
                    .map(i -> new TopicPartition(topic, i.partition())).toList();
            c.assign(tps);
            c.seekToBeginning(tps);
            long end = c.endOffsets(tps).values().stream().mapToLong(Long::longValue).sum();
            List<String> out = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 10_000;
            while (out.size() < end && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<byte[], byte[]> r : c.poll(Duration.ofMillis(500))) {
                    out.add(new String(r.value(), StandardCharsets.UTF_8));
                }
            }
            return out;
        }
    }

    private static RedriveJobRequest job(String source, String target, Long from, Long to, String expression,
                                         String filter, boolean dryRun) {
        return new RedriveJobRequest("local", source, null, from, to, target, expression, filter, dryRun);
    }

    @Test
    @DisplayName("redrives an offset range, filtered and transformed")
    void rangeWithFilterAndTransform() throws Exception {
        String dlq = topic(1);
        String target = topic(1);
        publish(dlq, 0, 10);

        RedriveJob done = service.submit(job(dlq, target, 2L, 7L, "$merge([$, {\"fixed\": true}])",
                "status = 'bad'", false), "alice");

        assertThat(done.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(done.total()).isEqualTo(6);       // offsets 2..7
        assertThat(done.scanned()).isEqualTo(6);
        assertThat(done.produced()).isEqualTo(3);    // 2, 4, 6
        assertThat(done.filtered()).isEqualTo(3);
        assertThat(done.failed()).isZero();
        assertThat(readAll(target)).hasSize(3).allMatch(v -> v.contains("\"fixed\":true") && v.contains("bad"));
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM audit_trail WHERE action = 'REDRIVE_JOB' AND \"user\" = 'alice'",
                Integer.class)).isEqualTo(1);
    }

    @Test
    @DisplayName("dry run produces nothing and returns samples; the real run then produces; a retry skips everything")
    void dryRunThenRunThenRetry() throws Exception {
        String dlq = topic(2);
        String target = topic(1);
        publish(dlq, 0, 4);
        publish(dlq, 1, 3);

        RedriveJob dry = service.submit(job(dlq, target, null, null, "{\"id\": n}", null, true), "alice");
        assertThat(dry.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(dry.produced()).isEqualTo(7);
        assertThat(dry.samples()).hasSize(3);
        assertThat(dry.samples().get(0)).containsKeys("before", "after");
        assertThat(String.valueOf(dry.samples().get(0).get("after"))).contains("\"id\"");
        assertThat(readAll(target)).isEmpty();

        RedriveJob real = service.submit(dry.toRequest().withDryRun(false), "alice");
        assertThat(real.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(real.produced()).isEqualTo(7);
        assertThat(readAll(target)).hasSize(7);

        RedriveJob again = service.retry(real.id(), "bob");
        assertThat(again.id()).isNotEqualTo(real.id());
        assertThat(again.createdBy()).isEqualTo("bob");
        assertThat(again.produced()).isZero();
        assertThat(again.skipped()).isEqualTo(7);
        assertThat(readAll(target)).hasSize(7);

        RedriveJob dryAfter = service.submit(job(dlq, target, null, null, null, null, true), "alice");
        assertThat(dryAfter.skipped()).isEqualTo(7);
    }

    @Test
    @DisplayName("transform errors are counted per message and do not stop the job")
    void perMessageFailures() throws Exception {
        String dlq = topic(1);
        String target = topic(1);
        publish(dlq, 0, 3);

        RedriveJob done = service.submit(job(dlq, target, null, null, "$error('boom')", null, false), "alice");

        assertThat(done.status()).isEqualTo(JobStatus.COMPLETED);
        assertThat(done.failed()).isEqualTo(3);
        assertThat(done.errors()).hasSize(3);
        assertThat(done.errors().get(0).reason()).containsIgnoringCase("boom");
        assertThat(readAll(target)).isEmpty();
    }

    @Test
    @DisplayName("a missing target topic fails the job without creating the topic")
    void missingTarget() throws Exception {
        String dlq = topic(1);
        publish(dlq, 0, 2);

        RedriveJob done = service.submit(job(dlq, "nope-" + UUID.randomUUID(), null, null, null, null, false), "alice");

        assertThat(done.status()).isEqualTo(JobStatus.FAILED);
        assertThat(done.error()).contains("does not exist");
    }

    @Test
    @DisplayName("max-messages-per-job fails a job that is too big")
    void jobLimit() throws Exception {
        limits.setMaxMessagesPerJob(5);
        String dlq = topic(1);
        String target = topic(1);
        publish(dlq, 0, 6);

        RedriveJob done = service.submit(job(dlq, target, null, null, null, null, false), "alice");

        assertThat(done.status()).isEqualTo(JobStatus.FAILED);
        assertThat(done.error()).contains("max-messages-per-job");
        assertThat(readAll(target)).isEmpty();
    }

    @Test
    @DisplayName("bad input is rejected before a job is created")
    void validation() throws Exception {
        String dlq = topic(1);
        assertThatThrownBy(() -> service.submit(job(dlq, dlq, 5L, 2L, null, null, true), "a"))
                .isInstanceOf(ResponseStatusException.class).hasMessageContaining("fromOffset");
        assertThatThrownBy(() -> service.submit(job(dlq, dlq, null, null, "$uppercase(", null, true), "a"))
                .hasMessageContaining("expression");
        assertThatThrownBy(() -> service.submit(job(dlq, dlq, null, null, null, "a =", true), "a"))
                .hasMessageContaining("filter");
        assertThatThrownBy(() -> service.submit(
                new RedriveJobRequest("prod", dlq, null, null, null, dlq, null, null, true), "a"))
                .hasMessageContaining("Unknown cluster");
        assertThat(service.list()).isEmpty();
    }

    @Test
    @DisplayName("a queued job can be cancelled and then never runs; finished jobs cannot be cancelled")
    void cancelQueued() throws Exception {
        executor = queued::add;
        String dlq = topic(1);
        String target = topic(1);
        publish(dlq, 0, 2);

        RedriveJob job = service.submit(job(dlq, target, null, null, null, null, false), "alice");
        assertThat(job.status()).isEqualTo(JobStatus.QUEUED);
        assertThat(service.cancel(job.id()).status()).isEqualTo(JobStatus.CANCELLED);

        queued.forEach(Runnable::run);
        assertThat(service.get(job.id()).status()).isEqualTo(JobStatus.CANCELLED);
        assertThat(readAll(target)).isEmpty();
        assertThatThrownBy(() -> service.cancel(job.id())).hasMessageContaining("already CANCELLED");
    }

    @Test
    @DisplayName("jobs left QUEUED or RUNNING by a previous process are marked INTERRUPTED at startup")
    void abandonedJobs() throws Exception {
        executor = queued::add;
        String dlq = topic(1);
        RedriveJob job = service.submit(job(dlq, dlq, null, null, null, null, true), "alice");

        service.markAbandonedJobs();

        RedriveJob after = service.get(job.id());
        assertThat(after.status()).isEqualTo(JobStatus.INTERRUPTED);
        assertThat(after.error()).contains("Retry");
    }
}
