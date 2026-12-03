package com.dlqrevive.codec;

/** Codecs for tests that do not involve a Schema Registry. */
public final class TestCodecs {
    private TestCodecs() {
    }

    public static ValueCodec noRegistry() {
        return new ValueCodec((registry, id) -> {
            throw new SchemaRegistryException("no registry in this test");
        });
    }
}
