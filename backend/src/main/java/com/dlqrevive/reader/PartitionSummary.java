package com.dlqrevive.reader;

/**
 * Offsets of one DLQ partition. {@code messageCount} is {@code endOffset - beginningOffset},
 * which is exact for normal topics and an upper bound for compacted or transactional ones.
 */
public record PartitionSummary(int partition, long beginningOffset, long endOffset, long messageCount) {
}
