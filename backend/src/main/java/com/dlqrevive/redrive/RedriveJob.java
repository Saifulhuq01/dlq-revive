package com.dlqrevive.redrive;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** A redrive job and its progress. In a dry run, {@code produced} means "would be produced". */
public record RedriveJob(
        UUID id,
        JobStatus status,
        boolean dryRun,
        String createdBy,
        OffsetDateTime createdAt,
        OffsetDateTime updatedAt,
        OffsetDateTime finishedAt,
        String cluster,
        String sourceTopic,
        List<Integer> partitions,
        Long fromOffset,
        Long toOffset,
        String targetTopic,
        String expression,
        String filter,
        long total,
        long scanned,
        long produced,
        long skipped,
        long failed,
        long filtered,
        String error,
        List<RedriveError> errors,
        List<Map<String, Object>> samples) {

    RedriveJobRequest toRequest() {
        return new RedriveJobRequest(cluster, sourceTopic, partitions, fromOffset, toOffset, targetTopic,
                expression, filter, dryRun);
    }
}
