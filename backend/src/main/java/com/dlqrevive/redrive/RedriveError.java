package com.dlqrevive.redrive;

/** Why one message was not produced. */
public record RedriveError(String topic, int partition, long offset, String reason) {
}
