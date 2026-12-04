package com.dlqrevive.api;

import com.dlqrevive.cluster.ClusterRegistry;
import com.dlqrevive.cluster.KafkaCluster;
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
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.http.MediaType;

import java.util.List;

@RestController
@RequestMapping("/dlq")
public class DlqController {
    private static final Logger log = LoggerFactory.getLogger(DlqController.class);
    /** Used when a GET request names no cluster; matches the cluster built from KAFKA_BOOTSTRAP_SERVERS. */
    static final String DEFAULT_CLUSTER = "local";

    private final DLQReader dlqReader;
    private final com.dlqrevive.audit.AuditLogger auditLogger;
    private final JsonataEngine jsonataEngine;
    private final RedriveEngine redriveEngine;
    private final ClusterRegistry clusters;

    public DlqController(DLQReader dlqReader, com.dlqrevive.audit.AuditLogger auditLogger,
            JsonataEngine jsonataEngine, RedriveEngine redriveEngine, ClusterRegistry clusters) {
        this.dlqReader = dlqReader;
        this.auditLogger = auditLogger;
        this.jsonataEngine = jsonataEngine;
        this.redriveEngine = redriveEngine;
        this.clusters = clusters;
    }

    /** The clusters this backend is configured for. Bootstrap addresses only — never credentials. */
    @GetMapping("/clusters")
    public List<ClusterInfo> listClusters() {
        return clusters.all().stream().map(c -> new ClusterInfo(c.name(), c.bootstrapServers(),
                c.schemaRegistry() != null)).toList();
    }

    /** Topics on a cluster. Doubles as the "test connection" call. */
    @GetMapping("/clusters/{cluster}/topics")
    public List<String> listTopics(@PathVariable String cluster) {
        return dlqReader.listTopics(clusters.get(cluster));
    }

    @GetMapping("/{topic}/partitions")
    public List<PartitionSummary> getPartitions(
            @PathVariable String topic,
            @RequestParam(defaultValue = DEFAULT_CLUSTER) String cluster) {
        log.info("REST request to list partitions of topic: {}", topic);
        return dlqReader.listPartitions(clusters.get(cluster), topic);
    }

    @GetMapping("/{topic}/messages")
    public MessagePage getMessages(
            @PathVariable String topic,
            @RequestParam(defaultValue = DEFAULT_CLUSTER) String cluster,
            @RequestParam(defaultValue = "0") @Min(0) int partition,
            @RequestParam(defaultValue = "0") @Min(0) long fromOffset,
            // Values above 100 are capped by DLQReader, not rejected.
            @RequestParam(defaultValue = "10") @Min(1) int limit,
            Authentication auth) {

        log.info("REST request to read messages from topic: {}, partition: {}, fromOffset: {}, limit: {}",
                topic, partition, fromOffset, limit);

        KafkaCluster kafkaCluster = clusters.get(cluster);
        auditLogger.logBrowse(auth.getName(), cluster, topic, partition, fromOffset);

        return dlqReader.readMessages(kafkaCluster, topic, partition, fromOffset, limit);
    }

    @PostMapping("/transform/preview")
    public TransformPreviewResponse previewTransform(@RequestBody TransformPreviewRequest request,
                                                     Authentication auth) {
        log.info("REST request to preview transformation");
        auditLogger.logPreview(auth.getName(), request.expression());

        try {
            String output = jsonataEngine.transform(request.sampleMessage(), request.expression());
            return new TransformPreviewResponse(request.sampleMessage(), output, true, null);
        } catch (Exception e) {
            log.debug("Transformation preview failed: {}", e.getMessage());
            return new TransformPreviewResponse(request.sampleMessage(), null, false, e.getMessage());
        }
    }

    @PostMapping("/redrive")
    public RedriveSummary executeRedrive(@Valid @RequestBody RedriveRequest request, Authentication auth) {
        log.info("REST request to redrive {} messages to topic: {}",
                request.getMessages().size(), request.getTargetTopic());
        return redriveEngine.executeRedrive(request, auth.getName());
    }

    @PostMapping(value = "/redrive/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter executeRedriveStream(@Valid @RequestBody RedriveRequest request, Authentication auth) {
        log.info("REST request to stream redrive {} messages to topic: {}",
                request.getMessages().size(), request.getTargetTopic());
        return redriveEngine.executeRedriveStream(request, auth.getName());
    }

    public record ClusterInfo(String name, String bootstrapServers, boolean schemaRegistry) {
    }

    public record TransformPreviewRequest(String expression, String sampleMessage) {
    }

    public record TransformPreviewResponse(String input, String output, boolean valid, String error) {
    }
}
