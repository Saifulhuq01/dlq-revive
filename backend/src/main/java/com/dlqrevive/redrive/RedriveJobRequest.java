package com.dlqrevive.redrive;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.util.List;

/**
 * A background redrive over a whole topic, some partitions, or an offset range.
 *
 * @param partitions null or empty = every partition
 * @param fromOffset inclusive; null = earliest available
 * @param toOffset   inclusive; null = the end offset when the job starts (later messages are not included)
 * @param filter     optional JSONata predicate; only messages for which it is truthy are redriven
 * @param dryRun     transform, filter and check idempotency, but produce nothing
 */
public record RedriveJobRequest(
        @NotBlank(message = "Cluster is required") String cluster,
        @NotBlank(message = "Source topic is required") String sourceTopic,
        List<@Min(0) Integer> partitions,
        @Min(0) Long fromOffset,
        @Min(0) Long toOffset,
        @NotBlank(message = "Target topic is required") String targetTopic,
        String expression,
        String filter,
        boolean dryRun) {

    public RedriveJobRequest withDryRun(boolean dryRun) {
        return new RedriveJobRequest(cluster, sourceTopic, partitions, fromOffset, toOffset, targetTopic,
                expression, filter, dryRun);
    }
}
