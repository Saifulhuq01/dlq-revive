package com.dlqrevive.reader;

import java.util.List;

/**
 * One page of DLQ messages from a single partition.
 *
 * @param fromOffset      offset the page actually started at (raised to beginningOffset if the
 *                        requested offset was already deleted by retention)
 * @param nextOffset      offset to request for the next page (last returned offset + 1)
 * @param beginningOffset first offset still available in the partition
 * @param endOffset       offset the next produced message will get (log end)
 * @param hasMore         true if messages exist at or after nextOffset
 */
public record MessagePage(String topic, int partition, long fromOffset, long nextOffset,
                          long beginningOffset, long endOffset, boolean hasMore,
                          List<DLQMessage> messages) {
}
