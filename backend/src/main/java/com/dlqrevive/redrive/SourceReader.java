package com.dlqrevive.redrive;

import com.dlqrevive.cluster.KafkaCluster;

import java.util.Collection;
import java.util.Map;
import java.util.Set;

/** Reads the original DLQ records (and topic IDs) that a redrive refers to. */
public interface SourceReader {

    /** Topic name → topic ID for each topic that exists. Missing topics are absent from the map. */
    Map<String, String> topicIds(KafkaCluster cluster, Set<String> topics);

    /** Coordinates → record for each message that still exists. Missing ones are absent from the map. */
    Map<RedriveMessage, SourceRecord> fetch(KafkaCluster cluster, Collection<RedriveMessage> messages);
}
