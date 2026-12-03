package com.dlqrevive.redrive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * IdempotencyGuard — per-message redrive state in {@code redrive_log}.
 *
 * <p>Key: (source topic, partition, offset, target topic). Each message moves through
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
    public ClaimResult claim(String topic, int partition, long offset, String targetTopic, String user) {
        LocalDateTime now = LocalDateTime.now();

        int inserted = jdbcTemplate.update(
                "INSERT INTO redrive_log (topic, partition, \"offset\", target_topic, status, " +
                "redriven_at, updated_at, redriven_by) VALUES (?, ?, ?, ?, 'PENDING', ?, ?, ?) " +
                "ON CONFLICT (topic, partition, \"offset\", target_topic) DO NOTHING",
                topic, partition, offset, targetTopic, now, now, user);
        if (inserted == 1) {
            return ClaimResult.CLAIMED;
        }

        // Row exists: retry it if the previous attempt FAILED or was abandoned mid-produce.
        int reclaimed = jdbcTemplate.update(
                "UPDATE redrive_log SET status = 'PENDING', updated_at = ?, redriven_by = ?, last_error = NULL " +
                "WHERE topic = ? AND partition = ? AND \"offset\" = ? AND target_topic = ? " +
                "AND (status = 'FAILED' OR (status = 'PENDING' AND updated_at < ?))",
                now, user, topic, partition, offset, targetTopic, now.minus(STALE_CLAIM_AFTER));
        if (reclaimed == 1) {
            log.info("Re-claimed {}:{}:{} -> {} for retry", topic, partition, offset, targetTopic);
            return ClaimResult.CLAIMED;
        }

        List<String> status = jdbcTemplate.queryForList(
                "SELECT status FROM redrive_log " +
                "WHERE topic = ? AND partition = ? AND \"offset\" = ? AND target_topic = ?",
                String.class, topic, partition, offset, targetTopic);
        return !status.isEmpty() && "DONE".equals(status.get(0))
                ? ClaimResult.ALREADY_DONE
                : ClaimResult.IN_PROGRESS;
    }

    /** Call only after Kafka acknowledged the produce. */
    public void markDone(String topic, int partition, long offset, String targetTopic) {
        jdbcTemplate.update(
                "UPDATE redrive_log SET status = 'DONE', updated_at = ?, last_error = NULL " +
                "WHERE topic = ? AND partition = ? AND \"offset\" = ? AND target_topic = ?",
                LocalDateTime.now(), topic, partition, offset, targetTopic);
    }

    /** Releases the claim so a later redrive can retry this message. */
    public void markFailed(String topic, int partition, long offset, String targetTopic, String error) {
        String trimmed = error == null ? null
                : error.length() > MAX_ERROR_LENGTH ? error.substring(0, MAX_ERROR_LENGTH) : error;
        jdbcTemplate.update(
                "UPDATE redrive_log SET status = 'FAILED', updated_at = ?, last_error = ? " +
                "WHERE topic = ? AND partition = ? AND \"offset\" = ? AND target_topic = ?",
                LocalDateTime.now(), trimmed, topic, partition, offset, targetTopic);
    }
}
