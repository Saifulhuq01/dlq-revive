package com.dlqrevive.api;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping("/dlq/audit")
public class AuditController {

    private final JdbcTemplate jdbcTemplate;

    public AuditController(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public record AuditEntry(long id, String action, String user, String cluster, String topic, int messageCount,
                             Integer produced, Integer skipped, Integer failed, String detail,
                             OffsetDateTime timestamp, String sessionId) {}

    /** Newest first. Filters are exact matches and combine with AND. */
    @GetMapping
    public List<AuditEntry> getAuditTrail(
            @RequestParam(required = false) String topic,
            @RequestParam(required = false) String action,
            @RequestParam(required = false) String user,
            @RequestParam(defaultValue = "100") @Min(1) @Max(1000) int limit) {

        StringBuilder sql = new StringBuilder(
                "SELECT id, action, \"user\", cluster, topic, message_count, produced, skipped, failed, detail, " +
                "timestamp, session_id FROM audit_trail WHERE 1=1");
        List<Object> params = new ArrayList<>();
        if (topic != null && !topic.isBlank()) {
            sql.append(" AND topic = ?");
            params.add(topic);
        }
        if (action != null && !action.isBlank()) {
            sql.append(" AND action = ?");
            params.add(action);
        }
        if (user != null && !user.isBlank()) {
            sql.append(" AND \"user\" = ?");
            params.add(user);
        }
        sql.append(" ORDER BY timestamp DESC, id DESC LIMIT ?");
        params.add(limit);

        return jdbcTemplate.query(sql.toString(),
                (rs, rowNum) -> new AuditEntry(
                        rs.getLong("id"),
                        rs.getString("action"),
                        rs.getString("user"),
                        rs.getString("cluster"),
                        rs.getString("topic"),
                        rs.getInt("message_count"),
                        (Integer) rs.getObject("produced"),
                        (Integer) rs.getObject("skipped"),
                        (Integer) rs.getObject("failed"),
                        rs.getString("detail"),
                        rs.getObject("timestamp", OffsetDateTime.class),
                        rs.getString("session_id")
                ), params.toArray());
    }
}
