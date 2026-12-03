package com.dlqrevive.redrive;

import com.dlqrevive.redrive.IdempotencyGuard.ClaimResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * IdempotencyGuard against a real PostgreSQL — the guarantees live in SQL
 * (ON CONFLICT, the unique index, row locking), so mocking JdbcTemplate proves nothing.
 * Skipped automatically when Docker is not available.
 */
@Testcontainers(disabledWithoutDocker = true)
class IdempotencyGuardTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:15-alpine");

    private static final String DLQ = "payments.dlq";
    private static final String TARGET = "payments.retry";
    private static final String TOPIC_ID = "AAAAAAAAAAAAAAAAAAAAAA";

    private JdbcTemplate jdbc;
    private IdempotencyGuard guard;

    @BeforeEach
    void setUp() {
        PGSimpleDataSource ds = new PGSimpleDataSource();
        ds.setUrl(POSTGRES.getJdbcUrl());
        ds.setUser(POSTGRES.getUsername());
        ds.setPassword(POSTGRES.getPassword());
        jdbc = new JdbcTemplate(ds);
        jdbc.execute("DROP TABLE IF EXISTS redrive_log, transform_templates, audit_trail");
        applySchema();
        guard = new IdempotencyGuard(jdbc);
    }

    private void applySchema() {
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(jdbc.getDataSource());
    }

    private static RedriveKey key(long offset, String target) {
        return new RedriveKey(DLQ, TOPIC_ID, 0, offset, target);
    }

    private String status(long offset, String target) {
        return jdbc.queryForObject(
                "SELECT status FROM redrive_log WHERE topic = ? AND partition = 0 AND \"offset\" = ? AND target_topic = ?",
                String.class, DLQ, offset, target);
    }

    @Test
    @DisplayName("first claim wins; a second claim while PENDING is IN_PROGRESS")
    void claim_thenInProgress() {
        assertThat(guard.claim(key(1L, TARGET), "u")).isEqualTo(ClaimResult.CLAIMED);
        assertThat(guard.claim(key(1L, TARGET), "u")).isEqualTo(ClaimResult.IN_PROGRESS);
        assertThat(status(1L, TARGET)).isEqualTo("PENDING");
    }

    @Test
    @DisplayName("DONE messages are never redriven again")
    void done_isSkipped() {
        guard.claim(key(2L, TARGET), "u");
        guard.markDone(key(2L, TARGET));

        assertThat(guard.claim(key(2L, TARGET), "u")).isEqualTo(ClaimResult.ALREADY_DONE);
        assertThat(status(2L, TARGET)).isEqualTo("DONE");
    }

    @Test
    @DisplayName("a FAILED send can be retried (old code skipped it forever)")
    void failed_isRetryable() {
        guard.claim(key(3L, TARGET), "u");
        guard.markFailed(key(3L, TARGET), "broker unavailable");

        assertThat(status(3L, TARGET)).isEqualTo("FAILED");
        assertThat(guard.claim(key(3L, TARGET), "u")).isEqualTo(ClaimResult.CLAIMED);
        assertThat(status(3L, TARGET)).isEqualTo("PENDING");
    }

    @Test
    @DisplayName("a PENDING claim abandoned by a crashed pod becomes retryable after the stale window")
    void stalePending_isReclaimed() {
        guard.claim(key(4L, TARGET), "u");
        jdbc.update("UPDATE redrive_log SET updated_at = NOW() - INTERVAL '1 hour' WHERE \"offset\" = 4");

        assertThat(guard.claim(key(4L, TARGET), "u")).isEqualTo(ClaimResult.CLAIMED);
    }

    @Test
    @DisplayName("the same DLQ message can be redriven to a different target topic")
    void differentTarget_isIndependent() {
        guard.claim(key(5L, TARGET), "u");
        guard.markDone(key(5L, TARGET));

        assertThat(guard.claim(key(5L, "payments.v2"), "u")).isEqualTo(ClaimResult.CLAIMED);
    }

    @Test
    @DisplayName("concurrent redrives of the same message: exactly one wins, no exceptions")
    void concurrentClaims_exactlyOneWins() throws Exception {
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ClaimResult>> results = new ArrayList<>();
        Callable<ClaimResult> task = () -> {
            start.await();
            return guard.claim(key(6L, TARGET), "u");
        };
        for (int i = 0; i < threads; i++) {
            results.add(pool.submit(task));
        }
        start.countDown();

        int claimed = 0;
        for (Future<ClaimResult> r : results) {
            if (r.get() == ClaimResult.CLAIMED) claimed++;
        }
        pool.shutdown();

        assertThat(claimed).isEqualTo(1);
    }

    @Test
    @DisplayName("schema.sql upgrades a database created by the old schema and is safe to re-run")
    void schema_upgradesLegacyTable() {
        jdbc.execute("DROP TABLE redrive_log");
        jdbc.execute("CREATE TABLE redrive_log (id BIGSERIAL PRIMARY KEY, topic VARCHAR(255) NOT NULL, " +
                "partition INT NOT NULL, \"offset\" BIGINT NOT NULL, redriven_at TIMESTAMP NOT NULL DEFAULT NOW(), " +
                "redriven_by VARCHAR(100) NOT NULL, UNIQUE(topic, partition, \"offset\"))");
        jdbc.update("INSERT INTO redrive_log (topic, partition, \"offset\", redriven_by) VALUES (?, 0, 7, 'u')", DLQ);

        applySchema();
        applySchema(); // idempotent

        assertThat(status(7L, "")).isEqualTo("DONE");
        assertThat(guard.claim(key(7L, TARGET), "u")).isEqualTo(ClaimResult.CLAIMED);
        Integer keyColumns = jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns " +
                "WHERE table_name = 'redrive_log' AND column_name = 'source_topic_id'", Integer.class);
        assertThat(keyColumns).isEqualTo(1);
    }

    @Test
    @DisplayName("a deleted-and-recreated topic (new topic ID) is not mistaken for the old one")
    void recreatedTopic_isIndependent() {
        guard.claim(key(8L, TARGET), "u");
        guard.markDone(key(8L, TARGET));

        RedriveKey sameOffsetNewTopic = new RedriveKey(DLQ, "BBBBBBBBBBBBBBBBBBBBBB", 0, 8L, TARGET);
        assertThat(guard.claim(sameOffsetNewTopic, "u")).isEqualTo(ClaimResult.CLAIMED);
        assertThat(guard.claim(key(8L, TARGET), "u")).isEqualTo(ClaimResult.ALREADY_DONE);
    }
}
