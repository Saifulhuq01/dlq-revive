package com.dlqrevive.redrive;

import com.dlqrevive.audit.AuditLogger;
import com.dlqrevive.redrive.IdempotencyGuard.ClaimResult;
import com.dlqrevive.transform.JsonataEngine;
import com.dlqrevive.transform.TransformationException;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * RedriveEngine unit tests: the claim → produce → mark ordering, using a mocked Kafka producer.
 * The SQL behind the guard is covered against real Postgres in IdempotencyGuardTest.
 */
@ExtendWith(MockitoExtension.class)
class RedriveEngineTest {

    private static final String DLQ = "payments.dlq";
    private static final String TARGET = "payments.retry";

    @Mock private IdempotencyGuard guard;
    @Mock private JsonataEngine jsonata;
    @Mock private AuditLogger audit;
    @Mock private Producer<String, String> producer;
    @Captor private ArgumentCaptor<ProducerRecord<String, String>> sent;
    private RedriveEngine engine;

    @BeforeEach
    void setUp() {
        engine = new RedriveEngine(guard, jsonata, audit, servers -> producer);
    }

    private static RedriveMessage msg(long offset) {
        return RedriveMessage.builder().topic(DLQ).partition(0).offset(offset)
                .key("k" + offset).value("{\"id\":" + offset + "}").build();
    }

    private static RedriveRequest request(String expression, RedriveMessage... messages) {
        return RedriveRequest.builder()
                .bootstrapServers("localhost:9092")
                .targetTopic(TARGET)
                .expression(expression)
                .messages(List.of(messages))
                .user("api-user")
                .sessionId("sess-1")
                .build();
    }

    private void sendSucceeds() {
        when(producer.send(any())).thenReturn(CompletableFuture.completedFuture((RecordMetadata) null));
    }

    @Test
    @DisplayName("happy path: claim, produce with origin header, then mark DONE")
    void produced_marksDone() {
        when(guard.claim(DLQ, 0, 1L, TARGET, "api-user")).thenReturn(ClaimResult.CLAIMED);
        sendSucceeds();

        RedriveSummary summary = engine.executeRedrive(request(null, msg(1)));

        assertThat(summary.getProduced()).isEqualTo(1);
        var inOrder = inOrder(guard, producer);
        inOrder.verify(guard).claim(DLQ, 0, 1L, TARGET, "api-user");
        inOrder.verify(producer).send(sent.capture());
        inOrder.verify(guard).markDone(DLQ, 0, 1L, TARGET);
        verify(guard, never()).markFailed(any(), anyInt(), anyLong(), any(), any());

        ProducerRecord<String, String> record = sent.getValue();
        assertThat(record.topic()).isEqualTo(TARGET);
        assertThat(record.key()).isEqualTo("k1");
        assertThat(new String(record.headers().lastHeader(RedriveEngine.ORIGIN_HEADER).value(),
                StandardCharsets.UTF_8)).isEqualTo("payments.dlq/0/1");
    }

    @Test
    @DisplayName("failed send releases the claim as FAILED (old code left it 'redriven' forever)")
    void sendFailure_marksFailed_notDone() {
        when(guard.claim(DLQ, 0, 2L, TARGET, "api-user")).thenReturn(ClaimResult.CLAIMED);
        when(producer.send(any())).thenReturn(CompletableFuture.failedFuture(new TimeoutException("broker down")));

        RedriveSummary summary = engine.executeRedrive(request(null, msg(2)));

        assertThat(summary.getFailed()).isEqualTo(1);
        verify(guard).markFailed(eq(DLQ), eq(0), eq(2L), eq(TARGET), contains("broker down"));
        verify(guard, never()).markDone(any(), anyInt(), anyLong(), any());
    }

    @Test
    @DisplayName("already-DONE and in-progress messages are skipped without producing")
    void notClaimed_isSkipped() {
        when(guard.claim(DLQ, 0, 3L, TARGET, "api-user")).thenReturn(ClaimResult.ALREADY_DONE);
        when(guard.claim(DLQ, 0, 4L, TARGET, "api-user")).thenReturn(ClaimResult.IN_PROGRESS);

        RedriveSummary summary = engine.executeRedrive(request(null, msg(3), msg(4)));

        assertThat(summary.getSkipped()).isEqualTo(2);
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a transform error fails the message before anything is claimed")
    void transformFailure_doesNotClaim() {
        when(jsonata.transform(anyString(), eq("bad"))).thenThrow(new TransformationException("boom"));

        RedriveSummary summary = engine.executeRedrive(request("bad", msg(5)));

        assertThat(summary.getFailed()).isEqualTo(1);
        verify(guard, never()).claim(any(), anyInt(), anyLong(), any(), any());
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("a database error while claiming fails the message without producing")
    void claimError_doesNotProduce() {
        when(guard.claim(any(), anyInt(), anyLong(), any(), any())).thenThrow(new RuntimeException("db down"));

        RedriveSummary summary = engine.executeRedrive(request(null, msg(6)));

        assertThat(summary.getFailed()).isEqualTo(1);
        verify(producer, never()).send(any());
    }

    @Test
    @DisplayName("one bad message does not stop the rest of the batch; audit gets exact counts")
    void mixedBatch_continuesAndAudits() {
        when(guard.claim(DLQ, 0, 7L, TARGET, "api-user")).thenReturn(ClaimResult.CLAIMED);
        when(guard.claim(DLQ, 0, 8L, TARGET, "api-user")).thenReturn(ClaimResult.ALREADY_DONE);
        when(guard.claim(DLQ, 0, 9L, TARGET, "api-user")).thenReturn(ClaimResult.CLAIMED);
        when(producer.send(any()))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("x")))
                .thenReturn(CompletableFuture.completedFuture((RecordMetadata) null));

        RedriveSummary summary = engine.executeRedrive(request(null, msg(7), msg(8), msg(9)));

        assertThat(summary.getProduced()).isEqualTo(1);
        assertThat(summary.getSkipped()).isEqualTo(1);
        assertThat(summary.getFailed()).isEqualTo(1);
        verify(audit).logRedrive(TARGET, 1, 1, 1, "api-user", "sess-1");
        verify(producer).close();
    }

    @Test
    @DisplayName("throws 402 when message count exceeds 100")
    void rejectsBulkRedrive_over100messages() {
        List<RedriveMessage> messages = new ArrayList<>();
        for (int i = 0; i < 101; i++) {
            messages.add(msg(i));
        }
        RedriveRequest request = request(null);
        request.setMessages(messages);

        assertThatThrownBy(() -> engine.executeRedrive(request)).hasMessageContaining("Free tier limit");
        verify(producer, never()).send(any());
    }
}
