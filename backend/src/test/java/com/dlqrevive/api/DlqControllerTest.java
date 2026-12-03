package com.dlqrevive.api;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.security.SecurityConfig;
import org.springframework.security.test.context.support.WithMockUser;
import com.dlqrevive.reader.DLQMessage;
import com.dlqrevive.reader.DLQReader;
import com.dlqrevive.reader.MessagePage;
import com.dlqrevive.reader.PartitionSummary;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import com.dlqrevive.transform.JsonataEngine;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * API contract tests for DlqController using Spring MockMvc.
 *
 * These validate the REST contract between the Angular frontend and Spring Boot backend.
 * Bugs here mean the frontend breaks silently — the user sees a blank screen or
 * cryptic error messages instead of actionable feedback.
 *
 * Production bugs these tests catch:
 * - Frontend can't parse response → blank screen
 * - Missing required params → NPE → 500 instead of 400
 * - CORS misconfiguration → Angular can't reach backend at all
 * - Audit logging called on every request (compliance requirement)
 */
@WebMvcTest(DlqController.class)
@Import({DlqControllerTest.Clusters.class, SecurityConfig.class}) // explicit: @Nested classes don't discover it
@WithMockUser(username = "alice", roles = {"VIEWER", "OPERATOR"})
class DlqControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private DLQReader dlqReader;

    @MockBean
    private AuditLogger auditLogger;

    @MockBean
    private JsonataEngine jsonataEngine;

    @MockBean
    private com.dlqrevive.redrive.RedriveEngine redriveEngine;

    private static final KafkaCluster LOCAL = new KafkaCluster("local", "localhost:9092", null);

    /** @MockBean's automatic reset does not reach @Nested tests once a config is @Import-ed. */
    @org.junit.jupiter.api.AfterEach
    void resetMocks() {
        org.mockito.Mockito.reset(dlqReader, auditLogger, jsonataEngine, redriveEngine);
    }

    @TestConfiguration
    static class Clusters {
        @Bean
        ClusterRegistry clusterRegistry() {
            return ClusterRegistry.of(LOCAL, new KafkaCluster("prod", "broker:9093",
                    Map.of("sasl.jaas.config", "secret-password")));
        }
    }

    private static MessagePage page(List<DLQMessage> messages) {
        return new MessagePage("payments.dlq", 0, 0, messages.size(), 0, messages.size(), false, messages);
    }

    // ===== HAPPY PATH TESTS =====

    @Nested
    @DisplayName("Happy Path — Valid Requests")
    class HappyPath {

        @Test
        @DisplayName("GET /dlq/{topic}/messages with valid params returns 200 + JSON")
        void getMessages_validRequest_returns200WithJson() throws Exception {
            // Arrange — Mock DLQReader to return one message
            DLQMessage msg = DLQMessage.builder()
                    .topic("payments.dlq")
                    .partition(0)
                    .offset(0)
                    .key("key-0")
                    .value("{\"orderId\":\"ORD-1\",\"amount\":500}")
                    .timestamp(System.currentTimeMillis())
                    .headers(Map.of("error-reason", "Schema mismatch"))
                    .build();

            when(dlqReader.readMessages(eq(LOCAL), eq("payments.dlq"), eq(0), eq(0L), eq(10)))
                    .thenReturn(page(List.of(msg)));

            // Act + Assert
            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local")
                            .param("partition", "0")
                            .param("fromOffset", "0")
                            .param("limit", "10"))
                    .andExpect(status().isOk())
                    .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                    .andExpect(jsonPath("$.messages[0].topic").value("payments.dlq"))
                    .andExpect(jsonPath("$.messages[0].key").value("key-0"))
                    .andExpect(jsonPath("$.messages[0].offset").value(0))
                    .andExpect(jsonPath("$.messages[0].value").value("{\"orderId\":\"ORD-1\",\"amount\":500}"));
        }

        @Test
        @DisplayName("GET /dlq/{topic}/messages uses defaults for optional params")
        void getMessages_optionalParamsDefault_usesDefaults() throws Exception {
            // Every parameter has a default: cluster=local, partition=0, fromOffset=0, limit=10
            when(dlqReader.readMessages(eq(LOCAL), eq("payments.dlq"), eq(0), eq(0L), eq(10)))
                    .thenReturn(page(Collections.emptyList()));

            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.messages").isArray())
                    .andExpect(jsonPath("$.messages").isEmpty());
        }

        @Test
        @DisplayName("Empty topic returns empty array, not null or error")
        void getMessages_emptyTopic_returnsEmptyArray() throws Exception {
            when(dlqReader.readMessages(any(), anyString(), anyInt(), anyLong(), anyInt()))
                    .thenReturn(page(Collections.emptyList()));

            mockMvc.perform(get("/dlq/empty.dlq/messages")
                            .param("cluster", "local"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.messages").isEmpty())
                    .andExpect(jsonPath("$.hasMore").value(false));
        }

        @Test
        @DisplayName("GET /dlq/{topic}/partitions lists partitions with offsets")
        void getPartitions_returnsSummaries() throws Exception {
            when(dlqReader.listPartitions(LOCAL, "payments.dlq")).thenReturn(List.of(
                    new PartitionSummary(0, 0, 3, 3), new PartitionSummary(1, 2, 10, 8)));

            mockMvc.perform(get("/dlq/payments.dlq/partitions").param("cluster", "local"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[1].partition").value(1))
                    .andExpect(jsonPath("$[1].beginningOffset").value(2))
                    .andExpect(jsonPath("$[1].messageCount").value(8));
        }

        @Test
        @DisplayName("POST /dlq/transform/preview returns 200 + JSON")
        void previewTransform_returns200() throws Exception {
            when(jsonataEngine.transform(anyString(), anyString())).thenReturn("{\"status\":\"PENDING\"}");

            mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/dlq/transform/preview")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"expression\": \"{\\\"status\\\": $uppercase(status)}\", \"sampleMessage\": \"{\\\"status\\\": \\\"pending\\\"}\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.valid").value(true))
                    .andExpect(jsonPath("$.output").value("{\"status\":\"PENDING\"}"));
        }
    }

    // ===== INPUT VALIDATION TESTS =====

    @Nested
    @DisplayName("Input Validation — Must return 400, NEVER 500")
    class InputValidation {

        @Test
        @DisplayName("an unknown cluster returns 404 listing the configured clusters, and never reaches Kafka")
        void getMessages_unknownCluster_returns404() throws Exception {
            mockMvc.perform(get("/dlq/payments.dlq/messages").param("cluster", "staging"))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.detail").value("Unknown cluster 'staging'. Configured clusters: local, prod"));
            verifyNoInteractions(dlqReader);
        }

        @Test
        @DisplayName("a client can no longer send an arbitrary broker address (SSRF)")
        void bootstrapServersParam_isIgnored() throws Exception {
            when(dlqReader.readMessages(any(), anyString(), anyInt(), anyLong(), anyInt())).thenReturn(page(List.of()));

            mockMvc.perform(get("/dlq/payments.dlq/messages").param("bootstrapServers", "169.254.169.254:80"))
                    .andExpect(status().isOk());
            verify(dlqReader).readMessages(eq(LOCAL), eq("payments.dlq"), eq(0), eq(0L), eq(10));
        }

        @Test
        @DisplayName("GET /dlq/clusters lists names and addresses but never client properties (secrets)")
        void listClusters_hidesProperties() throws Exception {
            mockMvc.perform(get("/dlq/clusters"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$[0].name").value("local"))
                    .andExpect(jsonPath("$[1].bootstrapServers").value("broker:9093"))
                    .andExpect(content().string(org.hamcrest.Matchers.not(
                            org.hamcrest.Matchers.containsString("secret-password"))));
        }

        @Test
        @DisplayName("limit=0, negative partition or negative offset return 400 and never reach Kafka")
        void getMessages_invalidPaging_returns400() throws Exception {
            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local").param("limit", "0"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.startsWith("limit: ")));
            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local").param("partition", "-1"))
                    .andExpect(status().isBadRequest());
            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local").param("fromOffset", "-5"))
                    .andExpect(status().isBadRequest());

            verifyNoInteractions(dlqReader);
        }

        @Test
        @DisplayName("errors are RFC 7807 problem+json with the reason in 'detail'")
        void errors_areProblemDetails() throws Exception {
            when(dlqReader.readMessages(any(), anyString(), anyInt(), anyLong(), anyInt()))
                    .thenThrow(new org.springframework.web.server.ResponseStatusException(
                            org.springframework.http.HttpStatus.NOT_FOUND, "Topic 'ghost' does not exist"));

            mockMvc.perform(get("/dlq/ghost/messages").param("cluster", "local"))
                    .andExpect(status().isNotFound())
                    .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                    .andExpect(jsonPath("$.status").value(404))
                    .andExpect(jsonPath("$.detail").value("Topic 'ghost' does not exist"));
        }

        @Test
        @DisplayName("an invalid redrive body names the bad field in 'detail'")
        void redrive_emptyMessages_returns400WithField() throws Exception {
            mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/dlq/redrive")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"cluster\":\"local\",\"targetTopic\":\"t\",\"messages\":[]}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("messages: ")));
        }

        @Test
        @DisplayName("unexpected exceptions become a generic 500 problem without internals")
        void unexpectedError_isGeneric500() throws Exception {
            when(dlqReader.readMessages(any(), anyString(), anyInt(), anyLong(), anyInt()))
                    .thenThrow(new IllegalStateException("secret internal detail"));

            mockMvc.perform(get("/dlq/payments.dlq/messages").param("cluster", "local"))
                    .andExpect(status().isInternalServerError())
                    .andExpect(content().contentType(MediaType.APPLICATION_PROBLEM_JSON))
                    .andExpect(jsonPath("$.detail").value(
                            org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("secret"))));
        }
    }

    // ===== AUDIT LOGGING TESTS =====

    @Nested
    @DisplayName("Audit Logging — Compliance Requirement")
    class AuditLogging {

        @Test
        @DisplayName("Every browse request triggers audit log — required for compliance")
        void getMessages_validRequest_callsAuditLogger() throws Exception {
            // From Blueprint v2: "Every action logged to PostgreSQL with full traceability"
            // AuditLogger.logBrowse() MUST be called on every request.
            // If this test fails, the audit trail has gaps → compliance violation in fintech.
            when(dlqReader.readMessages(any(), anyString(), anyInt(), anyLong(), anyInt()))
                    .thenReturn(page(Collections.emptyList()));

            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local")
                            .param("partition", "2")
                            .param("fromOffset", "100"));

            verify(auditLogger, times(1)).logBrowse(
                    eq("alice"),
                    eq("local"),
                    eq("payments.dlq"),
                    eq(2),
                    eq(100L)
            );
        }
    }

    // ===== RESPONSE FORMAT TESTS =====

    @Nested
    @DisplayName("Response Format — Angular frontend depends on this contract")
    class ResponseFormat {

        @Test
        @DisplayName("Response includes all required fields for Angular mat-table")
        void getMessages_responseFormat_hasAllRequiredFields() throws Exception {
            // The Angular BrowseComponent expects these exact field names.
            // If we rename any field, the mat-table shows undefined.
            DLQMessage msg = DLQMessage.builder()
                    .topic("payments.dlq")
                    .partition(0)
                    .offset(42)
                    .key("payment-key")
                    .value("{\"data\":\"test\"}")
                    .timestamp(1714000000000L)
                    .headers(Map.of())
                    .build();

            when(dlqReader.readMessages(any(), anyString(), anyInt(), anyLong(), anyInt()))
                    .thenReturn(page(List.of(msg)));

            mockMvc.perform(get("/dlq/payments.dlq/messages")
                            .param("cluster", "local"))
                    .andExpect(jsonPath("$.messages[0].topic").exists())
                    .andExpect(jsonPath("$.messages[0].partition").exists())
                    .andExpect(jsonPath("$.messages[0].offset").exists())
                    .andExpect(jsonPath("$.messages[0].key").exists())
                    .andExpect(jsonPath("$.messages[0].value").exists())
                    .andExpect(jsonPath("$.messages[0].timestamp").exists())
                    .andExpect(jsonPath("$.messages[0].headers").exists())
                    .andExpect(jsonPath("$.nextOffset").exists())
                    .andExpect(jsonPath("$.hasMore").exists());
        }
    }

    // ===== REDRIVE ENDPOINT TESTS =====

    @Nested
    @DisplayName("Redrive Endpoint — POST /dlq/redrive")
    class RedriveEndpoint {

        @Test
        @DisplayName("POST /dlq/redrive returns 200 with RedriveSummary")
        void redrive_validRequest_returns200() throws Exception {
            com.dlqrevive.redrive.RedriveSummary summary = com.dlqrevive.redrive.RedriveSummary.builder()
                    .produced(3).skipped(0).failed(0)
                    .targetTopic("payments.retry")
                    .sessionId("sess-001")
                    .build();

            when(redriveEngine.executeRedrive(any(), eq("alice"))).thenReturn(summary);

            String body = """
                {
                    "cluster": "local",
                    "targetTopic": "payments.retry",
                    "expression": null,
                    "user": "someone-else",
                    "sessionId": "sess-001",
                    "messages": [
                        {"topic":"payments.dlq","partition":0,"offset":0},
                        {"topic":"payments.dlq","partition":0,"offset":1},
                        {"topic":"payments.dlq","partition":0,"offset":2}
                    ]
                }
                """;

            mockMvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/dlq/redrive")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(body))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.produced").value(3))
                    .andExpect(jsonPath("$.skipped").value(0))
                    .andExpect(jsonPath("$.failed").value(0))
                    .andExpect(jsonPath("$.targetTopic").value("payments.retry"));
        }
    }
}
