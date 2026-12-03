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
 *       schema-registry:
 *         url: https://registry.prod:8081
 *         basic-auth-user-info: ${PROD_SR_USER_INFO}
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
        private Registry schemaRegistry = new Registry();

        public Registry getSchemaRegistry() {
            return schemaRegistry;
        }

        public void setSchemaRegistry(Registry schemaRegistry) {
            this.schemaRegistry = schemaRegistry;
        }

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

    /** {@code dlq-revive.clusters.<name>.schema-registry.*} */
    public static class Registry {
        /** Empty = this cluster has no Schema Registry. */
        private String url;
        /** "user:password" for HTTP Basic auth (Confluent Cloud: "API_KEY:API_SECRET"). */
        private String basicAuthUserInfo;

        public String getUrl() {
            return url;
        }

        public void setUrl(String url) {
            this.url = url;
        }

        public String getBasicAuthUserInfo() {
            return basicAuthUserInfo;
        }

        public void setBasicAuthUserInfo(String basicAuthUserInfo) {
            this.basicAuthUserInfo = basicAuthUserInfo;
        }
    }
}
