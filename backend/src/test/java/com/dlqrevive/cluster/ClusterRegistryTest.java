package com.dlqrevive.cluster;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ClusterRegistryTest {

    private static ClusterRegistry bind(org.springframework.core.env.PropertySource<?> source) {
        MutablePropertySources sources = new MutablePropertySources();
        sources.addFirst(source);
        ClusterProperties props = new Binder(ConfigurationPropertySources.from(sources))
                .bindOrCreate("dlq-revive", ClusterProperties.class);
        return new ClusterRegistry(props);
    }

    @Test
    @DisplayName("YAML-style config with SASL properties (bracketed keys keep their dots)")
    void bindsYamlStyleConfig() {
        Map<String, Object> yaml = new LinkedHashMap<>();
        yaml.put("dlq-revive.clusters.local.bootstrap-servers", "localhost:9092");
        yaml.put("dlq-revive.clusters.prod.bootstrap-servers", "b1:9093,b2:9093");
        yaml.put("dlq-revive.clusters.prod.properties[security.protocol]", "SASL_SSL");
        yaml.put("dlq-revive.clusters.prod.properties[sasl.mechanism]", "SCRAM-SHA-512");

        ClusterRegistry registry = bind(new MapPropertySource("yaml", yaml));

        assertThat(registry.all()).extracting(KafkaCluster::name).containsExactly("local", "prod");
        assertThat(registry.get("prod").properties())
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512");
    }

    @Test
    @DisplayName("environment variables can define a cluster and its client properties")
    void bindsEnvironmentVariables() {
        Map<String, Object> env = Map.of(
                "DLQREVIVE_CLUSTERS_PROD_BOOTSTRAPSERVERS", "b1:9093",
                "DLQREVIVE_CLUSTERS_PROD_PROPERTIES_SECURITY_PROTOCOL", "SSL");

        ClusterRegistry registry = bind(new SystemEnvironmentPropertySource(
                StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, env));

        assertThat(registry.get("prod").bootstrapServers()).isEqualTo("b1:9093");
        assertThat(registry.get("prod").properties()).containsEntry("security.protocol", "SSL");
    }

    @Test
    @DisplayName("unknown names are a 404 that lists the configured clusters")
    void unknownCluster() {
        ClusterRegistry registry = ClusterRegistry.of(new KafkaCluster("local", "localhost:9092", null));

        assertThatThrownBy(() -> registry.get("prod"))
                .isInstanceOfSatisfying(ResponseStatusException.class, e -> {
                    assertThat(e.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(e.getReason()).isEqualTo("Unknown cluster 'prod'. Configured clusters: local");
                });
    }

    @Test
    @DisplayName("misconfiguration fails at startup, not on the first request")
    void invalidConfigFailsFast() {
        assertThatThrownBy(() -> bind(new MapPropertySource("empty", Map.of())))
                .hasMessageContaining("No Kafka clusters configured");
        assertThatThrownBy(() -> bind(new MapPropertySource("x",
                Map.of("dlq-revive.clusters.prod.properties[security.protocol]", "SSL"))))
                .hasMessageContaining("dlq-revive.clusters.prod.bootstrap-servers is required");
    }

    @Test
    @DisplayName("toString never includes client properties, which may hold secrets")
    void toStringHidesSecrets() {
        KafkaCluster c = new KafkaCluster("prod", "b:9093", Map.of("sasl.jaas.config", "password=\"hunter2\""));

        assertThat(c.toString()).isEqualTo("prod (b:9093)").doesNotContain("hunter2");
    }
}
