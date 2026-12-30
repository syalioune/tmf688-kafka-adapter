package com.syalioune.tmf688.adapter.domain;

/** Kafka record headers written by the publisher and read by filters (adapter and Connect predicate). */
public final class TmfHeaders {

    /** The Event {@code id}, as used in its {@code href}. */
    public static final String ID = "tmf.id";
    public static final String EVENT_ID = "tmf.eventId";
    public static final String EVENT_TYPE = "tmf.eventType";
    public static final String DOMAIN = "tmf.domain";
    public static final String PRIORITY = "tmf.priority";
    public static final String CORRELATION_ID = "tmf.correlationId";
    public static final String TITLE = "tmf.title";
    /** Owner of the topic, on topic notifications only. */
    public static final String TENANT = "tmf.tenant";

    // CloudEvents Kafka protocol binding, binary mode
    public static final String CE_SPECVERSION = "ce_specversion";
    public static final String CE_ID = "ce_id";
    public static final String CE_TYPE = "ce_type";
    public static final String CE_SOURCE = "ce_source";
    public static final String CE_TIME = "ce_time";
    public static final String CONTENT_TYPE = "content-type";

    private TmfHeaders() {
    }
}
