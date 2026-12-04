package com.dlqrevive.cluster;

import java.util.Map;

/**
 * A Kafka cluster DLQ Revive is allowed to talk to, configured server-side.
 *
 * @param name             the name clients refer to it by (e.g. "local", "prod-eu")
 * @param bootstrapServers broker addresses
 * @param properties       extra Kafka client properties: security.protocol, sasl.*, ssl.*, ...
 *                         May contain secrets, so it is never serialized or logged.
 */
public record KafkaCluster(String name, String bootstrapServers, Map<String, String> properties) {

    public KafkaCluster {
        properties = properties == null ? Map.of() : Map.copyOf(properties);
    }

    /** "name (bootstrap)" — safe to log and to show in error messages. */
    @Override
    public String toString() {
        return name + " (" + bootstrapServers + ")";
    }
}
