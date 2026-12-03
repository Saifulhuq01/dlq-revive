package com.dlqrevive.redrive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * IdempotencyGuard — per-message redrive state in {@code redrive_log}.
 *
 * <p>Key: {@link RedriveKey} — (source topic + topic ID, partition, offset, target topic). Each message moves through
 * {@code PENDING -> DONE} or {@code PENDING -> FAILED}. Every method here runs as its own
 * auto-committed statement, so state is durable the moment it is written — callers must NOT
 * wrap a whole batch in one transaction (that would undo the claims on a crash and cause
 * duplicates on retry).
 *
 * <p>Delivery semantics: <b>at-least-once</b>. Postgres and Kafka cannot be updated
 * atomically, so if the process dies after Kafka acknowledges a message but before it is
 * marked DONE, the row stays PENDING and is retried once it is older than the stale-claim
 * window. Every redriven record carries a {@value RedriveEngine#ORIGIN_HEADER} header so
 * downstream consumers can de-duplicate that rare case.
 */
@Component
public class IdempotencyGuard {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyGuard.class);

    /** A PENDING claim older than this is treated as abandoned (pod died mid-produce). */
    static final Duration STALE_CLAIM_AFTER = Duration.ofMinutes(5);

    private static final int MAX_ERROR_LENGTH = 1000;

    private static final String KEY_WHERE = "topic = ? AND source_topic_id = ? AND partition = ? " +
            "AND \"offset\" = ? AND target_topic = ?";

    public enum ClaimResult {
        /** Caller now owns this message and must produce it, then call markDone/markFailed. */
        CLAIMED,
        /** Message was already produced to this target topic. Skip it. */
        ALREADY_DONE,
        /** Another redrive is producing this message right now. Skip it. */
        IN_PROGRESS
    }

    private final JdbcTemplate jdbcTemplate;

    public IdempotencyGuard(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Atomically claims a message for redrive. Safe under concurrent redrives: the unique
     * index guarantees exactly one caller wins the INSERT, and the re-claim UPDATE is
     * row-locked by Postgres.
     */
    public ClaimResult claim(RedriveKey key, String user) {
        // All timestamps come from the database clock, so pods with skewed clocks agree on staleness.
        int inserted = jdbcTemplate.update(
                "INSERT INTO redrive_log (topic, source_topic_id, partition, \"offset\", target_topic, status, " +
                "redriven_at, updated_at, redriven_by) VALUES (?, ?, ?, ?, ?, 'PENDING', NOW(), NOW(), ?) " +
                "ON CONFLICT (topic, source_topic_id, partition, \"offset\", target_topic) DO NOTHING",
                key.topic(), key.topicId(), key.partition(), key.offset(), key.targetTopic(), user);
        if (inserted == 1) {
            return ClaimResult.CLAIMED;
        }

        // Row exists: retry it if the previous attempt FAILED or was abandoned mid-produce.
        int reclaimed = jdbcTemplate.update(
                "UPDATE redrive_log SET status = 'PENDING', updated_at = NOW(), redriven_by = ?, last_error = NULL " +
                "WHERE " + KEY_WHERE + " AND (status = 'FAILED' OR (status = 'PENDING' AND updated_at < NOW() - make_interval(secs => ?)))",
                user, key.topic(), key.topicId(), key.partition(), key.offset(), key.targetTopic(),
                STALE_CLAIM_AFTER.toSeconds());
        if (reclaimed == 1) {
            log.info("Re-claimed {} for retry", key);
            return ClaimResult.CLAIMED;
        }

        List<String> status = jdbcTemplate.queryForList(
                "SELECT status FROM redrive_log WHERE " + KEY_WHERE, String.class,
                key.topic(), key.topicId(), key.partition(), key.offset(), key.targetTopic());
        return !status.isEmpty() && "DONE".equals(status.get(0))
                ? ClaimResult.ALREADY_DONE
                : ClaimResult.IN_PROGRESS;
    }

    /** Read-only: has this message already been redriven to this target? Used by dry runs. */
    public boolean isDone(RedriveKey key) {
        return !jdbcTemplate.queryForList(
                "SELECT 1 FROM redrive_log WHERE " + KEY_WHERE + " AND status = 'DONE'", Integer.class,
                key.topic(), key.topicId(), key.partition(), key.offset(), key.targetTopic()).isEmpty();
    }

    /** Call only after Kafka acknowledged the produce. */
    public void markDone(RedriveKey key) {
        jdbcTemplate.update(
                "UPDATE redrive_log SET status = 'DONE', updated_at = NOW(), last_error = NULL WHERE " + KEY_WHERE,
                key.topic(), key.topicId(), key.partition(), key.offset(), key.targetTopic());
    }

    /** Releases the claim so a later redrive can retry this message. */
    public void markFailed(RedriveKey key, String error) {
        String trimmed = error == null ? null
                : error.length() > MAX_ERROR_LENGTH ? error.substring(0, MAX_ERROR_LENGTH) : error;
        jdbcTemplate.update(
                "UPDATE redrive_log SET status = 'FAILED', updated_at = NOW(), last_error = ? WHERE " + KEY_WHERE,
                trimmed,
                key.topic(), key.topicId(), key.partition(), key.offset(), key.targetTopic());
    }
}
