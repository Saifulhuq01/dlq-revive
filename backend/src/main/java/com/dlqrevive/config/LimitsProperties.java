package com.dlqrevive.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * {@code dlq-revive.limits.*} — operational limits. 0 means unlimited.
 */
@ConfigurationProperties(prefix = "dlq-revive.limits")
public class LimitsProperties {

    /** Messages in one synchronous redrive request (POST /dlq/redrive[/stream]). Larger jobs: /dlq/jobs. */
    private int maxMessagesPerRequest = 1000;

    /** Messages one background redrive job may cover. 0 = unlimited. */
    private long maxMessagesPerJob = 0;

    /** Saved transform templates in total. 0 = unlimited. */
    private int maxTemplates = 0;

    /** Redrive jobs that may run at the same time; more are queued. */
    private int jobThreads = 2;

    public int getMaxMessagesPerRequest() {
        return maxMessagesPerRequest;
    }

    public void setMaxMessagesPerRequest(int maxMessagesPerRequest) {
        this.maxMessagesPerRequest = maxMessagesPerRequest;
    }

    public long getMaxMessagesPerJob() {
        return maxMessagesPerJob;
    }

    public void setMaxMessagesPerJob(long maxMessagesPerJob) {
        this.maxMessagesPerJob = maxMessagesPerJob;
    }

    public int getMaxTemplates() {
        return maxTemplates;
    }

    public void setMaxTemplates(int maxTemplates) {
        this.maxTemplates = maxTemplates;
    }

    public int getJobThreads() {
        return jobThreads;
    }

    public void setJobThreads(int jobThreads) {
        this.jobThreads = jobThreads;
    }
}
