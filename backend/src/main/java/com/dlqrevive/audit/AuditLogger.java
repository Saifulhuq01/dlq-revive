package com.dlqrevive.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * AuditLogger — records who did what, where and with what result, in {@code audit_trail}.
 *
 * <p>The user is always the authenticated principal, never a value sent by the client.
 * Audit writes never fail the action they describe (e.g. a redrive whose messages were
 * already produced): a failed write is logged at ERROR instead.
 */
@Component
public class AuditLogger {

    private static final Logger log = LoggerFactory.getLogger(AuditLogger.class);
    private static final int MAX_DETAIL = 2000;

    public enum Action { BROWSE, PREVIEW, REDRIVE, REDRIVE_JOB, DRY_RUN, TEMPLATE_SAVE, TEMPLATE_DELETE }

    private final JdbcTemplate jdbcTemplate;

    public AuditLogger(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /** One redrive request: counts per outcome, and the error if it aborted. */
    public void logRedrive(String user, String cluster, String targetTopic, int requested,
                           int produced, int skipped, int failed, String sessionId, String detail) {
        write(Action.REDRIVE, user, cluster, targetTopic, requested, produced, skipped, failed, sessionId, detail);
        log.info("Audit: REDRIVE by {} on {} -> {}: requested={}, produced={}, skipped={}, failed={}, session={}{}",
                user, cluster, targetTopic, requested, produced, skipped, failed, sessionId,
                detail == null ? "" : " (" + detail + ")");
    }

    /** A finished background job (REDRIVE_JOB or DRY_RUN). For a dry run, produced = "would produce". */
    public void logJob(Action action, String user, String cluster, String targetTopic, long total,
                       long produced, long skipped, long failed, String jobId, String detail) {
        write(action, user, cluster, targetTopic, (int) Math.min(total, Integer.MAX_VALUE),
                (int) Math.min(produced, Integer.MAX_VALUE), (int) Math.min(skipped, Integer.MAX_VALUE),
                (int) Math.min(failed, Integer.MAX_VALUE), jobId, detail);
        log.info("Audit: {} {} by {} on {} -> {}: total={}, produced={}, skipped={}, failed={} ({})",
                action, jobId, user, cluster, targetTopic, total, produced, skipped, failed, detail);
    }

    public void logBrowse(String user, String cluster, String topic, int partition, long fromOffset) {
        write(Action.BROWSE, user, cluster, topic, 0, null, null, null, null,
                "partition " + partition + " from offset " + fromOffset);
    }

    public void logPreview(String user, String expression) {
        write(Action.PREVIEW, user, null, null, 0, null, null, null, null, "expression: " + expression);
    }

    public void logTemplate(Action action, String user, String templateName) {
        write(action, user, null, null, 0, null, null, null, null, "template: " + templateName);
    }

    private void write(Action action, String user, String cluster, String topic, int messageCount,
                       Integer produced, Integer skipped, Integer failed, String sessionId, String detail) {
        String trimmed = detail == null || detail.length() <= MAX_DETAIL ? detail : detail.substring(0, MAX_DETAIL) + "…";
        try {
            jdbcTemplate.update(
                    "INSERT INTO audit_trail (action, \"user\", cluster, topic, message_count, produced, skipped, " +
                    "failed, session_id, detail, timestamp) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NOW())",
                    action.name(), user, cluster, topic, messageCount, produced, skipped, failed, sessionId, trimmed);
        } catch (RuntimeException e) {
            log.error("AUDIT WRITE FAILED for {} by {} on {}/{}: {}", action, user, cluster, topic, e.getMessage(), e);
        }
    }
}
