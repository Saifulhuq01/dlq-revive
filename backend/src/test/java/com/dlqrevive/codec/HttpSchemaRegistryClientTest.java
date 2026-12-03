package com.dlqrevive.codec;

import com.dlqrevive.cluster.SchemaRegistry;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Against a real HTTP server speaking the Schema Registry API. */
class HttpSchemaRegistryClientTest {

    private HttpServer server;
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final List<String> authHeaders = new CopyOnWriteArrayList<>();
    private String url;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/schemas/ids/", exchange -> {
            requests.add(exchange.getRequestURI().getPath());
            authHeaders.add(String.valueOf(exchange.getRequestHeaders().getFirst("Authorization")));
            String id = exchange.getRequestURI().getPath().replace("/schemas/ids/", "");
            int status;
            String body;
            switch (id) {
                case "1" -> { status = 200; body = "{\"schema\":\"\\\"string\\\"\"}"; }
                case "2" -> { status = 200; body = "{\"schemaType\":\"PROTOBUF\",\"schema\":\"syntax\"}"; }
                case "401" -> { status = 401; body = "{}"; }
                default -> { status = 404; body = "{\"error_code\":40403}"; }
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        url = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    @DisplayName("fetches by id with Basic auth, defaults the type to AVRO, and caches")
    void fetchAndCache() {
        HttpSchemaRegistryClient client = new HttpSchemaRegistryClient();
        SchemaRegistry registry = new SchemaRegistry(url + "/", "key:secret");

        RegisteredSchema s = client.getById(registry, 1);
        client.getById(registry, 1);

        assertThat(s).isEqualTo(new RegisteredSchema(1, "AVRO", "\"string\""));
        assertThat(client.getById(registry, 2).type()).isEqualTo("PROTOBUF");
        assertThat(requests).containsExactly("/schemas/ids/1", "/schemas/ids/2");
        assertThat(authHeaders.get(0)).isEqualTo("Basic a2V5OnNlY3JldA==");
    }

    @Test
    @DisplayName("404 and 401 are explained, and failures are not retried for every message")
    void errors() {
        HttpSchemaRegistryClient client = new HttpSchemaRegistryClient();
        SchemaRegistry registry = new SchemaRegistry(url, null);

        assertThatThrownBy(() -> client.getById(registry, 99)).hasMessageContaining("Schema id 99 is not in");
        assertThatThrownBy(() -> client.getById(registry, 99)).hasMessageContaining("Schema id 99 is not in");
        assertThatThrownBy(() -> client.getById(registry, 401)).hasMessageContaining("rejected the credentials");
        assertThat(requests).containsExactly("/schemas/ids/99", "/schemas/ids/401");
        assertThat(authHeaders.get(0)).isEqualTo("null");
    }

    @Test
    @DisplayName("an unreachable registry fails fast for every id until the failure expires")
    void unreachable() throws IOException {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        HttpSchemaRegistryClient client = new HttpSchemaRegistryClient();
        SchemaRegistry registry = new SchemaRegistry("http://127.0.0.1:" + port, null);

        assertThatThrownBy(() -> client.getById(registry, 1)).hasMessageContaining("unreachable");
        long start = System.nanoTime();
        assertThatThrownBy(() -> client.getById(registry, 2)).hasMessageContaining("unreachable");
        assertThat(System.nanoTime() - start).isLessThan(50_000_000L);
    }

    @Test
    @DisplayName("only http(s) registry URLs are accepted")
    void urlValidation() {
        assertThatThrownBy(() -> new SchemaRegistry("file:///etc/passwd", null)).hasMessageContaining("http(s)");
        assertThat(new SchemaRegistry("https://sr:8081//", "u:p").toString()).isEqualTo("https://sr:8081 (with credentials)");
    }
}
