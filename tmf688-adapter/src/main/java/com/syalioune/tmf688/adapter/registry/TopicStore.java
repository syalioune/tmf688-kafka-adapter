package com.syalioune.tmf688.adapter.registry;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Topic metadata, in a compacted Kafka topic or in PostgreSQL ({@code tmf688.storage.type}). */
public interface TopicStore {

    /** Another live topic already uses the same Kafka topic. Only stores shared by all instances can tell. */
    class DuplicateTopicException extends RuntimeException {
        public DuplicateTopicException(Throwable cause) {
            super(cause);
        }
    }

    /** @return the live topic with this id */
    Optional<TopicEntry> findById(String id);

    /** @return live topics, oldest first */
    List<TopicEntry> findAll();

    boolean kafkaTopicInUse(String kafkaTopic);

    /** @return owners of the deleted topics that used this Kafka topic */
    Set<String> retiredOwners(String kafkaTopic);

    void save(TopicEntry entry);

    /** Deletes the topic but remembers that its Kafka topic belongs to {@code owner}. */
    void retire(TopicEntry entry, String owner);

    void delete(String id);

    /** @return true while the store can be trusted to answer */
    boolean isHealthy();
}
