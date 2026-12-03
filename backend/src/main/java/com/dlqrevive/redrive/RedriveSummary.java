package com.dlqrevive.redrive;

import lombok.Builder;
import lombok.Data;

import java.util.List;

@Data
@Builder
public class RedriveSummary {
    private int produced;
    private int skipped;
    private int failed;
    private String targetTopic;
    private String sessionId;
    /** First few failures with their reasons (capped so a large batch can't bloat the response). */
    private List<RedriveError> errors;
}
