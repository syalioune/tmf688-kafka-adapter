package com.syalioune.tmf688.adapter.registry;

import java.time.Instant;

/**
 * Topic metadata persisted in the compacted registry topic (key = id).
 *
 * @param tenant    owner, null if the topic was created while multi-tenancy was disabled
 * @param deletedAt set on a deleted topic whose Kafka topic was kept, to remember who owns the data
 * @param type      {@code @type} given at creation, may be null
 */
public record TopicEntry(
        String id,
        String name,
        String contentQuery,
        String headerQuery,
        String kafkaTopic,
        Instant createdAt,
        String tenant,
        Instant deletedAt,
        String type,
        String baseType,
        String schemaLocation) {

    public TopicEntry(String id, String name, String contentQuery, String headerQuery, String kafkaTopic,
                      Instant createdAt) {
        this(id, name, contentQuery, headerQuery, kafkaTopic, createdAt, null, null);
    }

    public TopicEntry(String id, String name, String contentQuery, String headerQuery, String kafkaTopic,
                      Instant createdAt, String tenant, Instant deletedAt) {
        this(id, name, contentQuery, headerQuery, kafkaTopic, createdAt, tenant, deletedAt, null, null, null);
    }

    /**
     * Source of the API level hubs: the notification topic. It is not a TMF Topic, hence the empty id, which no
     * request path can address.
     */
    public static TopicEntry notifications(String kafkaTopic) {
        return new TopicEntry("", "notifications", null, null, kafkaTopic, Instant.EPOCH);
    }

    TopicEntry deleted(String owner, Instant at) {
        return new TopicEntry(id, name, contentQuery, headerQuery, kafkaTopic, createdAt, owner, at, type, baseType,
                schemaLocation);
    }
}
