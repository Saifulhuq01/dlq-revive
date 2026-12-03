package com.dlqrevive.api;

import com.dlqrevive.reader.DLQReader;
import com.dlqrevive.reader.MessagePage;
import com.dlqrevive.reader.PartitionSummary;
import com.dlqrevive.redrive.RedriveEngine;
import com.dlqrevive.redrive.RedriveRequest;
import com.dlqrevive.redrive.RedriveSummary;
import com.dlqrevive.transform.JsonataEngine;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.http.MediaType;

import java.util.List;

@RestController
@RequestMapping("/dlq")
@CrossOrigin(origins = "http://localhost:4200")
public class DlqController {
    private static final Logger log = LoggerFactory.getLogger(DlqController.class);

    private final DLQReader dlqReader;
    private final com.dlqrevive.audit.AuditLogger auditLogger;
    private final JsonataEngine jsonataEngine;
    private final RedriveEngine redriveEngine;

    public DlqController(DLQReader dlqReader, com.dlqrevive.audit.AuditLogger auditLogger,
            JsonataEngine jsonataEngine, RedriveEngine redriveEngine) {
        this.dlqReader = dlqReader;
        this.auditLogger = auditLogger;
        this.jsonataEngine = jsonataEngine;
        this.redriveEngine = redriveEngine;
    }

    @GetMapping("/{topic}/partitions")
    public List<PartitionSummary> getPartitions(
            @PathVariable String topic,
            @RequestParam String bootstrapServers) {
        log.info("REST request to list partitions of topic: {}", topic);
        return dlqReader.listPartitions(bootstrapServers, topic);
    }

    @GetMapping("/{topic}/messages")
    public MessagePage getMessages(
            @PathVariable String topic,
            @RequestParam String bootstrapServers,
            @RequestParam(defaultValue = "0") @Min(0) int partition,
            @RequestParam(defaultValue = "0") @Min(0) long fromOffset,
            // Values above 100 are capped by DLQReader, not rejected.
            @RequestParam(defaultValue = "10") @Min(1) int limit) {

        log.info("REST request to read messages from topic: {}, partition: {}, fromOffset: {}, limit: {}",
                topic, partition, fromOffset, limit);

        // TODO: Replace "api-user" with actual authenticated user identity once Spring
        // Security is added
        auditLogger.logBrowse(topic, partition, fromOffset, "api-user");

        return dlqReader.readMessages(bootstrapServers, topic, partition, fromOffset, limit);
    }

    @PostMapping("/transform/preview")
    public TransformPreviewResponse previewTransform(@RequestBody TransformPreviewRequest request) {
        log.info("REST request to preview transformation");

        try {
            String output = jsonataEngine.transform(request.sampleMessage(), request.expression());
            return new TransformPreviewResponse(request.sampleMessage(), output, true, null);
        } catch (Exception e) {
            log.debug("Transformation preview failed: {}", e.getMessage());
            return new TransformPreviewResponse(request.sampleMessage(), null, false, e.getMessage());
        }
    }

    @PostMapping("/redrive")
    public RedriveSummary executeRedrive(@Valid @RequestBody RedriveRequest request) {
        log.info("REST request to redrive {} messages to topic: {}",
                request.getMessages().size(), request.getTargetTopic());
        return redriveEngine.executeRedrive(request);
    }

    @GetMapping(value = "/{topic}/messages/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamMessages(
            @PathVariable String topic,
            @RequestParam String bootstrapServers,
            @RequestParam(defaultValue = "0") int partition,
            @RequestParam(defaultValue = "0") long fromOffset) {

        log.info("REST request to stream messages from topic: {}, partition: {}, fromOffset: {}",
                topic, partition, fromOffset);

        auditLogger.logBrowse(topic, partition, fromOffset, "api-user");

        return dlqReader.streamMessages(bootstrapServers, topic, partition, fromOffset);
    }

    @PostMapping(value = "/redrive/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter executeRedriveStream(@Valid @RequestBody RedriveRequest request) {
        log.info("REST request to stream redrive {} messages to topic: {}",
                request.getMessages().size(), request.getTargetTopic());
        return redriveEngine.executeRedriveStream(request);
    }

    public record TransformPreviewRequest(String expression, String sampleMessage) {
    }

    public record TransformPreviewResponse(String input, String output, boolean valid, String error) {
    }
}
