package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
import com.dlqrevive.config.LimitsProperties;
import com.dlqrevive.redrive.IdempotencyGuard.ClaimResult;
import com.dlqrevive.transform.JsonataEngine;
import com.dlqrevive.transform.TransformationException;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * RedriveEngine unit tests: source re-read, header handling and the claim → produce → mark
 * ordering, with a mocked source reader and Kafka producer. The SQL behind the guard is covered
 * against real Postgres in IdempotencyGuardTest; the Kafka re-read in KafkaSourceReaderTest.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class RedriveEngineTest {

    private static final String DLQ = "payments.dlq";
    private static final String TOPIC_ID = "topic-id-1";
    private static final String TARGET = "payments.retry";

    @Mock private IdempotencyGuard guard;
    @Mock private JsonataEngine jsonata;
    @Mock private AuditLogger audit;
    @Mock private SourceReader source;
    @Mock private Producer<byte[], byte[]> producer;
    @Captor private ArgumentCaptor<ProducerRecord<byte[], byte[]>> sent;
    private RedriveEngine engine;

    /** What the fake Kafka "contains", keyed by coordinates. */
    private final Map<RedriveMessage, SourceRecord> inKafka = new HashMap<>();

    @BeforeEach
    void setUp() {
        LimitsProperties limits = new LimitsProperties();
        limits.setMaxMessagesPerRequest(100);
        engine = new RedriveEngine(guard, jsonata, audit, source,
                ClusterRegistry.of(new KafkaCluster("local", "localhost:9092", null)), limits,
                com.dlqrevive.codec.TestCodecs.noRegistry(), cluster -> producer);
        when(source.topicIds(any(), anySet())).thenReturn(Map.of(DLQ, TOPIC_ID, TARGET, "target-id"));
        when(source.fetch(any(), anyCollection())).thenAnswer(inv -> {
            Collection<RedriveMessage> asked = inv.getArgument(1);
            Map<RedriveMessage, SourceRecord> found = new HashMap<>();
            asked.forEach(m -> { if (inKafka.containsKey(m)) found.put(m, inKafka.get(m)); });
            return found;
        });
    }

    private static RedriveMessage msg(long offset) {
        return RedriveMessage.builder().topic(DLQ).partition(0).offset(offset).build();
    }

    private static RedriveKey key(long offset) {
        return new RedriveKey(DLQ, TOPIC_ID, 0, offset, TARGET);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Puts a JSON record at {@code offset} in the fake DLQ and returns its coordinates. */
    private RedriveMessage stored(long offset, Header... headers) {
        RedriveMessage m = msg(offset);
        inKafka.put(m, new SourceRecord(bytes("k" + offset), bytes("{\"id\":" + offset + "}"), List.of(headers)));
        return m;
    }

    private static RedriveRequest request(String expression, RedriveMessage... messages) {
        return RedriveRequest.builder()
                .cluster("local")
                .targetTopic(TARGET)
                .expression(expression)
                .messages(List.of(messages))
                .sessionId("sess-1")
                .build();
    }

    private void sendSucceeds() {
        when(producer.send(any())).thenReturn(CompletableFuture.completedFuture((RecordMetadata) null));
    }

    private static String header(ProducerRecord<byte[], byte[]> record, String key) {
        Header h = record.headers().lastHeader(key);
        return h == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("happy path: claim, produce the ORIGINAL key/value from Kafka, then mark DONE")
    void produced_marksDone() {
        RedriveMessage m = stored(1);
        when(guard.claim(key(1), "api-user")).thenReturn(ClaimResult.CLAIMED);
        sendSucceeds();

        RedriveSummary summary = engine.executeRedrive(request(null, m), "api-user");

        assertThat(summary.getProduced()).isEqualTo(1);
        assertThat(summary.getErrors()).isEmpty();
        var inOrder = inOrder(guard, producer);
        inOrder.verify(guard).claim(key(1), "api-user");
        inOrder.verify(producer).send(sent.capture());
        inOrder.verify(guard).markDone(key(1));
        verify(guard, never()).markFailed(any(), any());

        ProducerRecord<byte[], byte[]> record = sent.getValue();
        assertThat(record.topic()).isEqualTo(TARGET);
        assertThat(record.key()).isEqualTo(bytes("k1"));
        assertThat(record.value()).isEqualTo(bytes("{\"id\":1}"));
        assertThat(header(record, RedriveEngine.ORIGIN_HEADER)).isEqualTo("payments.dlq/0/1");
    }

    @Test
    @DisplayName("without an expression, binary values are republished byte-for-byte")
    void noExpression_isBytePassthrough() {
        byte[] avroLike = {0x00, 0x00, 0x00, 0x00, 0x2a, (byte) 0xff, (byte) 0xfe, 0x01};
        RedriveMessage m = msg(2);
        inKafka.put(m, new SourceRecord(null, avroLike, List.of()));
        when(guard.claim(key(2), "api-user")).thenReturn(ClaimResult.CLAIMED);
        sendSucceeds();

        engine.executeRedrive(request("  ", m), "api-user");

        verify(producer).send(sent.capture());
        assertThat(sent.getValue().value()).isEqualTo(avroLike);
        assertThat(sent.getValue().key()).isNull();
        verifyNoInteractions(jsonata);
    }

    @Test
    @DisplayName("original headers are kept; DLT failure headers and a stale origin header are dropped")
    void headers_copiedAndStripped() {
        RedriveMessage m = stored(3,
                new RecordHeader("__TypeId__", bytes("com.acme.Payment")),
                new RecordHeader("traceparent", bytes("00-abc-def-01")),
                new RecordHeader("kafka_dlt-exception-message", bytes("NPE")),
                new RecordHeader("kafka_dlt-original-offset", bytes("99")),
                new RecordHeader("__connect.errors.topic", bytes("payments")),
                new RecordHeader(RedriveEngine.ORIGIN_HEADER, bytes("older/0/1")));
        when(guard.claim(key(3), "api-user")).thenReturn(ClaimResult.CLAIMED);
        sendSucceeds();

        engine.executeRedrive(request(null, m), "api-user");

        verify(producer).send(sent.capture());
        List<String> keys = new ArrayList<>();
        sent.getValue().headers().forEach(h -> keys.add(h.key()));
        assertThat(keys).containsExactly("__TypeId__", "traceparent", RedriveEngine.ORIGIN_HEADER);
        assertThat(header(sent.getValue(), "__TypeId__")).isEqualTo("com.acme.Payment");
        assertThat(header(sent.getValue(), RedriveEngine.ORIGIN_HEADER)).isEqualTo("payments.dlq/0/3");
    }

    @Test
    @DisplayName("with an expression, the transformed value is produced with the original key")
    void expression_transformsValue() {
        RedriveMessage m = stored(4);
        when(jsonata.transform("{\"id\":4}", "$merge([$, {\"fixed\": true}])")).thenReturn("{\"id\":4,\"fixed\":true}");
        when(guard.claim(key(4), "api-user")).thenReturn(ClaimResult.CLAIMED);
        sendSucceeds();

        engine.executeRedrive(request("$merge([$, {\"fixed\": true}])", m), "api-user");

        verify(producer).send(sent.capture());
        assertThat(sent.getValue().value()).isEqualTo(bytes("{\"id\":4,\"fixed\":true}"));
        assertThat(sent.getValue().key()).isEqualTo(bytes("k4"));
    }

    @Test
    @DisplayName("a message no longer in Kafka fails with a reason and is never claimed")
    void missingSource_failsWithReason() {
        RedriveSummary summary = engine.executeRedrive(request(null, msg(5)), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        assertThat(summary.getErrors()).singleElement().satisfies(e -> {
            assertThat(e.offset()).isEqualTo(5);
            assertThat(e.reason()).contains("No message at payments.dlq:0:5");
        });
        verify(guard, never()).claim(any(), any());
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a source topic that does not exist fails every message in it")
    void missingTopic_failsWithReason() {
        when(source.topicIds(any(), anySet())).thenReturn(Map.of(TARGET, "target-id"));

        RedriveSummary summary = engine.executeRedrive(request(null, stored(6)), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        assertThat(summary.getErrors().get(0).reason()).contains("does not exist");
        verify(guard, never()).claim(any(), any());
    }

    @Test
    @DisplayName("a missing target topic fails the whole request with 404 before anything is claimed")
    void missingTarget_is404() {
        when(source.topicIds(any(), anySet())).thenReturn(Map.of(DLQ, TOPIC_ID));

        assertThatThrownBy(() -> engine.executeRedrive(request(null, stored(17)), "api-user"))
                .isInstanceOfSatisfying(ResponseStatusException.class, e -> {
                    assertThat(e.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(e.getReason()).contains("Target topic 'payments.retry' does not exist");
                });
        verify(guard, never()).claim(any(), any());
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a tombstone cannot be transformed")
    void tombstoneWithExpression_fails() {
        RedriveMessage m = msg(7);
        inKafka.put(m, new SourceRecord(bytes("k7"), null, List.of()));

        RedriveSummary summary = engine.executeRedrive(request("$", m), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        assertThat(summary.getErrors().get(0).reason()).contains("tombstone");
        verifyNoInteractions(jsonata);
    }

    @Test
    @DisplayName("failed send releases the claim as FAILED and reports the reason")
    void sendFailure_marksFailed_notDone() {
        RedriveMessage m = stored(8);
        when(guard.claim(key(8), "api-user")).thenReturn(ClaimResult.CLAIMED);
        when(producer.send(any())).thenReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")));

        RedriveSummary summary = engine.executeRedrive(request(null, m), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        assertThat(summary.getErrors().get(0).reason()).contains("broker down");
        verify(guard).markFailed(eq(key(8)), contains("broker down"));
        verify(guard, never()).markDone(any());
    }

    @Test
    @DisplayName("already-DONE and in-progress messages are skipped without producing")
    void notClaimed_isSkipped() {
        RedriveMessage a = stored(9);
        RedriveMessage b = stored(10);
        when(guard.claim(key(9), "api-user")).thenReturn(ClaimResult.ALREADY_DONE);
        when(guard.claim(key(10), "api-user")).thenReturn(ClaimResult.IN_PROGRESS);

        RedriveSummary summary = engine.executeRedrive(request(null, a, b), "api-user");

        assertThat(summary.getSkipped()).isEqualTo(2);
        assertThat(summary.getErrors()).isEmpty();
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a transform error fails the message before anything is claimed")
    void transformFailure_doesNotClaim() {
        RedriveMessage m = stored(11);
        when(jsonata.transform(anyString(), eq("bad"))).thenThrow(new TransformationException("boom"));

        RedriveSummary summary = engine.executeRedrive(request("bad", m), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        assertThat(summary.getErrors().get(0).reason()).isEqualTo("Transform failed: boom");
        verify(guard, never()).claim(any(), any());
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a database error while claiming fails the message without producing")
    void claimError_doesNotProduce() {
        RedriveMessage m = stored(12);
        when(guard.claim(any(), any())).thenThrow(new RuntimeException("db down"));

        RedriveSummary summary = engine.executeRedrive(request(null, m), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("one bad message does not stop the rest of the batch; audit gets exact counts")
    void mixedBatch_continuesAndAudits() {
        RedriveMessage a = stored(13);
        RedriveMessage b = stored(14);
        RedriveMessage c = stored(15);
        when(guard.claim(key(13), "api-user")).thenReturn(ClaimResult.CLAIMED);
        when(guard.claim(key(14), "api-user")).thenReturn(ClaimResult.ALREADY_DONE);
        when(guard.claim(key(15), "api-user")).thenReturn(ClaimResult.CLAIMED);
        when(producer.send(any()))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("x")))
                .thenReturn(CompletableFuture.completedFuture((RecordMetadata) null));

        RedriveSummary summary = engine.executeRedrive(request(null, a, b, c), "api-user");

        assertThat(summary.getProduced()).isEqualTo(1);
        assertThat(summary.getSkipped()).isEqualTo(1);
        assertThat(summary.getFailed()).isEqualTo(1);
        verify(audit).logRedrive(eq("api-user"), eq("local"), eq(TARGET), eq(3), eq(1), eq(1), eq(1),
                eq("sess-1"), eq("from payments.dlq"));
        verify(producer).close();
    }

    @Test
    @DisplayName("Kafka unreachable while re-reading → 504, and the attempt is still audited")
    void kafkaTimeout_translatedAndAudited() {
        when(source.topicIds(any(), anySet())).thenThrow(new TimeoutException("no brokers"));

        assertThatThrownBy(() -> engine.executeRedrive(request(null, stored(16)), "api-user"))
                .isInstanceOfSatisfying(ResponseStatusException.class,
                        e -> assertThat(e.getStatusCode()).isEqualTo(HttpStatus.GATEWAY_TIMEOUT));
        verify(audit).logRedrive(eq("api-user"), eq("local"), eq(TARGET), eq(1), eq(0), eq(0), eq(0),
                eq("sess-1"), contains("aborted: Timed out reaching cluster local"));
    }

    @Test
    @DisplayName("an unknown cluster name is a 404 and nothing is read or produced")
    void unknownCluster_is404() {
        RedriveRequest request = request(null, stored(18));
        request.setCluster("prod");

        assertThatThrownBy(() -> engine.executeRedrive(request, "api-user"))
                .isInstanceOfSatisfying(ResponseStatusException.class, e -> {
                    assertThat(e.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(e.getReason()).contains("Unknown cluster 'prod'").contains("local");
                });
        verifyNoInteractions(source, producer);
    }

    @Test
    @DisplayName("rejects a request over the configured message limit with 400, pointing at jobs")
    void rejectsRequestOverLimit() {
        List<RedriveMessage> messages = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            messages.add(msg(i));
        }
        RedriveRequest request = request(null);
        request.setMessages(messages);

        assertThatThrownBy(() -> engine.executeRedrive(request, "api-user"))
                .isInstanceOfSatisfying(ResponseStatusException.class, e -> {
                    assertThat(e.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
                    assertThat(e.getReason()).contains("limit is 100").contains("/dlq/jobs");
                });
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a binary (non-UTF-8) value cannot be transformed; the reason says to redrive it unchanged")
    void binaryWithExpression_fails() {
        inKafka.put(msg(9), new SourceRecord(null, new byte[]{(byte) 0xc3, (byte) 0x28}, List.of()));

        RedriveSummary summary = engine.executeRedrive(request("$", msg(9)), "api-user");

        assertThat(summary.getFailed()).isEqualTo(1);
        assertThat(summary.getErrors().get(0).reason()).contains("binary").contains("without an expression");
        verify(producer, never()).send(any());
        verifyNoInteractions(guard);
    }
}
