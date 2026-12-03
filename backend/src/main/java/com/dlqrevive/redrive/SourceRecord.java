package com.dlqrevive.redrive;

import org.apache.kafka.common.header.Header;

import java.util.List;

/** The original DLQ record as stored in Kafka: exact key/value bytes and headers. */
public record SourceRecord(byte[] key, byte[] value, List<Header> headers) {
}
