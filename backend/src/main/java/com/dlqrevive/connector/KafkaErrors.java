package com.dlqrevive.connector;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** Maps Kafka client failures to HTTP errors with messages a user can act on. */
public final class KafkaErrors {

    private KafkaErrors() {
    }

    public static ResponseStatusException translate(RuntimeException e, String bootstrapServers) {
        if (e instanceof ResponseStatusException rse) {
            return rse;
        }
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ConfigException) {
                return new ResponseStatusException(HttpStatus.BAD_REQUEST,
                        "Invalid bootstrap servers '" + bootstrapServers + "': " + t.getMessage(), e);
            }
            if (t instanceof TimeoutException) {
                return new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT,
                        "Timed out reaching Kafka at '" + bootstrapServers
                                + "'. Check the address and that the broker is up.", e);
            }
        }
        String detail = e instanceof KafkaException ? "Kafka error: " : "Error talking to Kafka: ";
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, detail + e.getMessage(), e);
    }
}
