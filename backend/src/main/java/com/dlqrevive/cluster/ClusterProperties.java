package com.dlqrevive.cluster;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@code dlq-revive.clusters.<name>.*} — the Kafka clusters this instance may connect to.
 *
 * <pre>
 * dlq-revive:
 *   clusters:
 *     local:
 *       bootstrap-servers: localhost:9092
 *     prod:
 *       bootstrap-servers: broker1:9093,broker2:9093
 *       properties:
 *         "[security.protocol]": SASL_SSL
 *         "[sasl.mechanism]": SCRAM-SHA-512
 *         "[sasl.jaas.config]": ${PROD_KAFKA_JAAS}
 * </pre>
 */
@ConfigurationProperties(prefix = "dlq-revive")
public class ClusterProperties {

    private Map<String, Cluster> clusters = new LinkedHashMap<>();

    public Map<String, Cluster> getClusters() {
        return clusters;
    }

    public void setClusters(Map<String, Cluster> clusters) {
        this.clusters = clusters;
    }

    public static class Cluster {
        private String bootstrapServers;
        private Map<String, String> properties = new LinkedHashMap<>();

        public String getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public Map<String, String> getProperties() {
            return properties;
        }

        public void setProperties(Map<String, String> properties) {
            this.properties = properties;
        }
    }
}
