package com.dlqrevive.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

/**
 * The only Kafka clusters DLQ Revive will connect to. Clients pick one by name; they can never
 * supply a broker address, so the API cannot be used to reach arbitrary hosts (SSRF).
 */
@Component
@EnableConfigurationProperties(ClusterProperties.class)
public class ClusterRegistry {

    private static final Logger log = LoggerFactory.getLogger(ClusterRegistry.class);

    /** Sorted by name, so listings don't depend on which config source defined a cluster. */
    private final Map<String, KafkaCluster> clusters = new TreeMap<>();

    @Autowired
    public ClusterRegistry(ClusterProperties properties) {
        properties.getClusters().forEach((name, c) -> {
            if (c.getBootstrapServers() == null || c.getBootstrapServers().isBlank()) {
                throw new IllegalStateException("dlq-revive.clusters." + name + ".bootstrap-servers is required");
            }
            ClusterProperties.Registry sr = c.getSchemaRegistry();
            SchemaRegistry registry = sr == null || sr.getUrl() == null || sr.getUrl().isBlank() ? null
                    : new SchemaRegistry(sr.getUrl(), sr.getBasicAuthUserInfo());
            clusters.put(name, new KafkaCluster(name, c.getBootstrapServers().trim(), c.getProperties(), registry));
        });
        if (clusters.isEmpty()) {
            throw new IllegalStateException("No Kafka clusters configured. Set KAFKA_BOOTSTRAP_SERVERS or "
                    + "dlq-revive.clusters.<name>.bootstrap-servers.");
        }
        log.info("Kafka clusters: {}", clusters.values());
    }

    /** For tests. */
    public static ClusterRegistry of(KafkaCluster... clusters) {
        ClusterProperties props = new ClusterProperties();
        for (KafkaCluster c : clusters) {
            ClusterProperties.Cluster cfg = new ClusterProperties.Cluster();
            cfg.setBootstrapServers(c.bootstrapServers());
            cfg.setProperties(new LinkedHashMap<>(c.properties()));
            if (c.schemaRegistry() != null) {
                cfg.getSchemaRegistry().setUrl(c.schemaRegistry().url());
                cfg.getSchemaRegistry().setBasicAuthUserInfo(c.schemaRegistry().userInfo());
            }
            props.getClusters().put(c.name(), cfg);
        }
        return new ClusterRegistry(props);
    }

    /** @throws ResponseStatusException 404 if no cluster has this name */
    public KafkaCluster get(String name) {
        KafkaCluster cluster = name == null ? null : clusters.get(name);
        if (cluster == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND,
                    "Unknown cluster '" + name + "'. Configured clusters: " + String.join(", ", clusters.keySet()));
        }
        return cluster;
    }

    public List<KafkaCluster> all() {
        return List.copyOf(clusters.values());
    }
}
