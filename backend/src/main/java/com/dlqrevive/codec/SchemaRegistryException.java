package com.dlqrevive.codec;

/** The registry could not be reached, rejected the credentials, or does not know the schema. */
public class SchemaRegistryException extends RuntimeException {
    public SchemaRegistryException(String message) {
        super(message);
    }

    public SchemaRegistryException(String message, Throwable cause) {
        super(message, cause);
    }
}
