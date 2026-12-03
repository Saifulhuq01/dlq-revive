package com.dlqrevive.codec;

import com.dlqrevive.cluster.SchemaRegistry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Confluent Schema Registry REST API: {@code GET /schemas/ids/{id}}. Schemas are immutable once
 * registered, so successful lookups are cached for the life of the process. Failures are
 * remembered for {@link #FAILURE_TTL}: a page of 100 messages must not wait 100 timeouts for an
 * unreachable registry.
 */
@Component
public class HttpSchemaRegistryClient implements SchemaRegistryClient {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final int MAX_CACHED = 10_000;
    static final Duration FAILURE_TTL = Duration.ofSeconds(30);

    private record Failure(SchemaRegistryException error, long until) {
    }

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(TIMEOUT)
            .followRedirects(HttpClient.Redirect.NEVER).build();
    private final ObjectMapper json = new ObjectMapper();
    private final Map<String, RegisteredSchema> cache = new ConcurrentHashMap<>();
    /** Keyed by "url#id" for a schema, or by "url" when the whole registry is unreachable. */
    private final Map<String, Failure> failures = new ConcurrentHashMap<>();

    @Override
    public RegisteredSchema getById(SchemaRegistry registry, int id) {
        String cacheKey = registry.url() + "#" + id;
        RegisteredSchema cached = cache.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        long now = System.currentTimeMillis();
        for (String key : new String[]{registry.url(), cacheKey}) {
            Failure failure = failures.get(key);
            if (failure != null && failure.until() > now) {
                throw failure.error();
            }
        }
        try {
            RegisteredSchema result = fetch(registry, id);
            if (cache.size() < MAX_CACHED) {
                cache.put(cacheKey, result);
            }
            return result;
        } catch (SchemaRegistryException e) {
            boolean wholeRegistry = e.getCause() != null; // network / interrupted
            if (failures.size() > MAX_CACHED) {
                failures.clear();
            }
            failures.put(wholeRegistry ? registry.url() : cacheKey, new Failure(e, now + FAILURE_TTL.toMillis()));
            throw e;
        }
    }

    private RegisteredSchema fetch(SchemaRegistry registry, int id) {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(registry.url() + "/schemas/ids/" + id))
                .timeout(TIMEOUT)
                .header("Accept", "application/vnd.schemaregistry.v1+json, application/json")
                .GET();
        if (registry.userInfo() != null) {
            request.header("Authorization", "Basic " + Base64.getEncoder()
                    .encodeToString(registry.userInfo().getBytes(StandardCharsets.UTF_8)));
        }

        HttpResponse<String> response;
        try {
            response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new SchemaRegistryException("Schema Registry " + registry.url() + " is unreachable: " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SchemaRegistryException("Interrupted while calling the Schema Registry", e);
        }

        int status = response.statusCode();
        if (status == 401 || status == 403) {
            throw new SchemaRegistryException("Schema Registry " + registry.url() + " rejected the credentials (HTTP "
                    + status + "). Check schema-registry.basic-auth-user-info.");
        }
        if (status == 404) {
            throw new SchemaRegistryException("Schema id " + id + " is not in the Schema Registry " + registry.url());
        }
        if (status != 200) {
            throw new SchemaRegistryException("Schema Registry " + registry.url() + " returned HTTP " + status
                    + " for schema id " + id);
        }
        try {
            JsonNode body = json.readTree(response.body());
            String schema = body.path("schema").asText(null);
            if (schema == null) {
                throw new SchemaRegistryException("Schema Registry response for id " + id + " has no schema");
            }
            return new RegisteredSchema(id, body.path("schemaType").asText("AVRO"), schema);
        } catch (IOException e) {
            throw new SchemaRegistryException("Schema Registry returned invalid JSON for schema id " + id);
        }
    }
}
