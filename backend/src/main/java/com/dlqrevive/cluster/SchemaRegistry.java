package com.dlqrevive.cluster;

import java.net.URI;

/**
 * A Confluent-compatible Schema Registry (Confluent, Redpanda, Apicurio in ccompat mode, Karapace).
 *
 * @param url      base URL, e.g. http://schema-registry:8081
 * @param userInfo "user:password" for HTTP Basic auth, or null. Never logged or serialized.
 */
public record SchemaRegistry(String url, String userInfo) {

    public SchemaRegistry {
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("Schema Registry url is required");
        }
        url = url.trim().replaceAll("/+$", "");
        URI parsed = URI.create(url);
        if (!"http".equals(parsed.getScheme()) && !"https".equals(parsed.getScheme())) {
            throw new IllegalArgumentException("Schema Registry url must be http(s): " + url);
        }
        userInfo = userInfo == null || userInfo.isBlank() ? null : userInfo;
    }

    @Override
    public String toString() {
        return url + (userInfo == null ? "" : " (with credentials)");
    }
}
