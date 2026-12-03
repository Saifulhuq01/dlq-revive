package com.dlqrevive.redrive;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * Coordinates of one DLQ message to redrive. The server re-reads the record itself from
 * Kafka, so the original key, value bytes and headers are used — never client-supplied content.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RedriveMessage {
    @NotBlank(message = "Message topic is required")
    private String topic;

    @Min(0)
    private int partition;

    @Min(0)
    private long offset;
}
