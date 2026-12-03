package com.dlqrevive.redrive;

public enum JobStatus {
    /** Waiting for a free job thread. */
    QUEUED,
    RUNNING,
    /** Every message in scope was processed (some may have failed — see the counts). */
    COMPLETED,
    /** The job could not run (missing topic, unreachable cluster, over the limit, ...). */
    FAILED,
    CANCELLED,
    /** The backend stopped while the job was queued or running. Retry it: DONE messages are skipped. */
    INTERRUPTED;

    public boolean isActive() {
        return this == QUEUED || this == RUNNING;
    }
}
