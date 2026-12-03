package com.dlqrevive.redrive;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Repository
public class RedriveJobRepository {

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;

    public RedriveJobRepository(JdbcTemplate jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    /** Live counters of a running job. */
    static final class Counters {
        long total;
        long scanned;
        long produced;
        long skipped;
        long failed;
        long filtered;
    }

    UUID insert(RedriveJobRequest r, String user) {
        UUID id = UUID.randomUUID();
        jdbc.update("INSERT INTO redrive_job (id, status, dry_run, created_by, cluster, source_topic, partitions, " +
                        "from_offset, to_offset, target_topic, expression, filter) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                id, JobStatus.QUEUED.name(), r.dryRun(), user, r.cluster(), r.sourceTopic(),
                r.partitions() == null || r.partitions().isEmpty() ? null
                        : r.partitions().stream().map(String::valueOf).collect(Collectors.joining(",")),
                r.fromOffset(), r.toOffset(), r.targetTopic(), blankToNull(r.expression()), blankToNull(r.filter()));
        return id;
    }

    Optional<RedriveJob> find(UUID id) {
        return jdbc.query("SELECT * FROM redrive_job WHERE id = ?", mapper(), id).stream().findFirst();
    }

    List<RedriveJob> list(int limit) {
        return jdbc.query("SELECT * FROM redrive_job ORDER BY created_at DESC LIMIT ?", mapper(), limit);
    }

    /** QUEUED → RUNNING; false if the job was cancelled before it started. */
    boolean markRunning(UUID id) {
        return jdbc.update("UPDATE redrive_job SET status = 'RUNNING', updated_at = NOW() " +
                "WHERE id = ? AND status = 'QUEUED'", id) == 1;
    }

    /** QUEUED → CANCELLED (a running job is cancelled by its runner). */
    boolean cancelQueued(UUID id) {
        return jdbc.update("UPDATE redrive_job SET status = 'CANCELLED', updated_at = NOW(), finished_at = NOW() " +
                "WHERE id = ? AND status = 'QUEUED'", id) == 1;
    }

    void progress(UUID id, Counters c) {
        jdbc.update("UPDATE redrive_job SET total = ?, scanned = ?, produced = ?, skipped = ?, failed = ?, " +
                        "filtered = ?, updated_at = NOW() WHERE id = ?",
                c.total, c.scanned, c.produced, c.skipped, c.failed, c.filtered, id);
    }

    void finish(UUID id, JobStatus status, String error, Counters c, List<RedriveError> errors,
                List<Map<String, Object>> samples) {
        jdbc.update("UPDATE redrive_job SET status = ?, error = ?, total = ?, scanned = ?, produced = ?, skipped = ?, " +
                        "failed = ?, filtered = ?, errors = ?, samples = ?, updated_at = NOW(), finished_at = NOW() " +
                        "WHERE id = ?",
                status.name(), error, c.total, c.scanned, c.produced, c.skipped, c.failed, c.filtered,
                write(errors), write(samples), id);
    }

    /** Jobs left QUEUED/RUNNING by a previous process can never finish: mark them INTERRUPTED. */
    int markAbandonedInterrupted() {
        return jdbc.update("UPDATE redrive_job SET status = 'INTERRUPTED', updated_at = NOW(), finished_at = NOW(), " +
                "error = COALESCE(error, 'The backend stopped while this job was running. Retry it: messages " +
                "already redriven are skipped.') WHERE status IN ('QUEUED', 'RUNNING')");
    }

    private RowMapper<RedriveJob> mapper() {
        return (rs, i) -> new RedriveJob(
                rs.getObject("id", UUID.class),
                JobStatus.valueOf(rs.getString("status")),
                rs.getBoolean("dry_run"),
                rs.getString("created_by"),
                rs.getObject("created_at", OffsetDateTime.class),
                rs.getObject("updated_at", OffsetDateTime.class),
                rs.getObject("finished_at", OffsetDateTime.class),
                rs.getString("cluster"),
                rs.getString("source_topic"),
                partitions(rs.getString("partitions")),
                (Long) rs.getObject("from_offset"),
                (Long) rs.getObject("to_offset"),
                rs.getString("target_topic"),
                rs.getString("expression"),
                rs.getString("filter"),
                rs.getLong("total"),
                rs.getLong("scanned"),
                rs.getLong("produced"),
                rs.getLong("skipped"),
                rs.getLong("failed"),
                rs.getLong("filtered"),
                rs.getString("error"),
                read(rs.getString("errors"), new TypeReference<List<RedriveError>>() {}),
                read(rs.getString("samples"), new TypeReference<List<Map<String, Object>>>() {}));
    }

    private static List<Integer> partitions(String csv) {
        return csv == null ? null : Arrays.stream(csv.split(",")).map(Integer::valueOf).toList();
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }

    private String write(Object value) {
        try {
            return value == null ? null : json.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private <T> List<T> read(String value, TypeReference<List<T>> type) {
        try {
            return value == null ? List.of() : json.readValue(value, type);
        } catch (Exception e) {
            return List.of();
        }
    }
}
