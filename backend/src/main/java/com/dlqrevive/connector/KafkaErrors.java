package com.dlqrevive.connector;

import com.dlqrevive.cluster.KafkaCluster;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** Maps Kafka client failures to HTTP errors with messages a user can act on. */
public final class KafkaErrors {

    private KafkaErrors() {
    }

    public static ResponseStatusException translate(RuntimeException e, KafkaCluster cluster) {
        if (e instanceof ResponseStatusException rse) {
            return rse;
        }
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof ConfigException) {
                return new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                        "Cannot connect to cluster " + cluster + ": " + t.getMessage()
                                + ". Check its configuration.", e);
            }
            if (t instanceof AuthenticationException) {
                return new ResponseStatusException(HttpStatus.BAD_GATEWAY,
                        "Authentication to cluster " + cluster + " failed: " + t.getMessage(), e);
            }
            if (t instanceof AuthorizationException) {
                return new ResponseStatusException(HttpStatus.FORBIDDEN,
                        "Cluster " + cluster + " denied access: " + t.getMessage()
                                + ". Check the ACLs of DLQ Revive's Kafka principal.", e);
            }
            if (t instanceof TimeoutException) {
                return new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT,
                        "Timed out reaching cluster " + cluster + ". Check that the brokers are up and "
                                + "reachable from the DLQ Revive backend.", e);
            }
        }
        String detail = e instanceof KafkaException ? "Kafka error on cluster " : "Error talking to cluster ";
        return new ResponseStatusException(HttpStatus.BAD_GATEWAY, detail + cluster + ": " + e.getMessage(), e);
    }
}
