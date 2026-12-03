package com.dlqrevive.redrive;

/**
 * Idempotency key for one redrive: a source message (identified by topic name AND topic ID, so a
 * deleted-and-recreated topic whose offsets restart at 0 is a different source) plus the target topic.
 */
public record RedriveKey(String topic, String topicId, int partition, long offset, String targetTopic) {

    @Override
    public String toString() {
        return topic + ":" + partition + ":" + offset + " -> " + targetTopic;
    }
}
