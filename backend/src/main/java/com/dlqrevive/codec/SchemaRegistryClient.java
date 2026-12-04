package com.dlqrevive.codec;

import com.dlqrevive.cluster.SchemaRegistry;

/** Looks up schemas by id. Read-only: DLQ Revive never registers schemas. */
public interface SchemaRegistryClient {

    /** @throws SchemaRegistryException if the schema cannot be fetched */
    RegisteredSchema getById(SchemaRegistry registry, int id);
}
