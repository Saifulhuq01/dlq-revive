package com.dlqrevive.redrive;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RedriveRequest {
    /** Name of a configured cluster (see GET /dlq/clusters). Source and target are on this cluster. */
    @NotBlank(message = "Cluster is required")
    private String cluster;

    @NotBlank(message = "Target topic is required")
    private String targetTopic;

    private String expression;

    @NotEmpty(message = "At least one message is required")
    @Valid
    private List<RedriveMessage> messages;

    @NotBlank(message = "User identifier is required")
    private String user;

    @NotBlank(message = "Session ID is required")
    private String sessionId;
}
