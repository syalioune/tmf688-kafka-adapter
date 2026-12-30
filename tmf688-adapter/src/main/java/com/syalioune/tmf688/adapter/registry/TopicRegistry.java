package com.syalioune.tmf688.adapter.registry;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.storage.CompactedLog;
import com.syalioune.tmf688.adapter.storage.ConditionalOnKafkaStorage;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Topic metadata store backed by a compacted Kafka topic, materialised in memory on every instance.
 * <p>
 * Writes are applied locally right away (read-your-writes on the serving instance); other instances converge within
 * one poll interval.
 */
@Component
@ConditionalOnKafkaStorage
public class TopicRegistry implements TopicStore, SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(TopicRegistry.class);

    private final Map<String, TopicEntry> byId = new ConcurrentHashMap<>();
    /** Deleted topics whose Kafka topic still holds a tenant's data. */
    private final Map<String, TopicEntry> retired = new ConcurrentHashMap<>();
    private final JsonMapper mapper;
    private final CompactedLog records;

    public TopicRegistry(KafkaTemplate<String, String> template,
                         ConsumerFactory<String, String> consumerFactory,
                         KafkaAdmin kafkaAdmin,
                         JsonMapper mapper,
                         Tmf688Properties props) {
        this.mapper = mapper;
        var config = props.topics();
        this.records = new CompactedLog(template, consumerFactory, kafkaAdmin,
                TopicBuilder.name(config.registryTopic())
                        .partitions(1)
                        .replicas(config.registryReplicationFactor())
                        .compact()
                        .build(),
                "tmf688-topic-registry", config.registryLoadTimeout(), props.events().publishTimeout(), this::apply);
    }

    // ---------------------------------------------------------------- queries

    @Override
    public Optional<TopicEntry> findById(String id) {
        return Optional.ofNullable(byId.get(id));
    }

    @Override
    public boolean kafkaTopicInUse(String kafkaTopic) {
        return byId.values().stream().anyMatch(t -> t.kafkaTopic().equals(kafkaTopic));
    }

    @Override
    public Set<String> retiredOwners(String kafkaTopic) {
        return retired.values().stream()
                .filter(t -> t.kafkaTopic().equals(kafkaTopic))
                .map(TopicEntry::tenant)
                .collect(Collectors.toSet());
    }

    @Override
    public List<TopicEntry> findAll() {
        return byId.values().stream().sorted(Comparator.comparing(TopicEntry::createdAt)).toList();
    }

    // ---------------------------------------------------------------- commands

    @Override
    public void save(TopicEntry entry) {
        records.write(entry.id(), mapper.writeValueAsString(entry));
        index(entry);
    }

    @Override
    public void retire(TopicEntry entry, String owner) {
        save(entry.deleted(owner, Instant.now()));
    }

    @Override
    public void delete(String id) {
        records.write(id, null); // tombstone
        forget(id);
    }

    private void index(TopicEntry entry) {
        if (entry.deletedAt() == null) {
            retired.remove(entry.id());
            byId.put(entry.id(), entry);
        } else {
            byId.remove(entry.id());
            retired.put(entry.id(), entry);
        }
    }

    private void forget(String id) {
        byId.remove(id);
        retired.remove(id);
    }

    private void apply(String key, String value) {
        if (value == null) {
            forget(key);
            return;
        }
        try {
            index(mapper.readValue(value, TopicEntry.class));
        } catch (JacksonException e) {
            log.warn("Skipping unreadable registry record key={}", key, e);
        }
    }

    // ---------------------------------------------------------------- lifecycle

    @Override
    public void start() {
        records.start();
        log.info("Topic registry loaded: {} topic(s)", byId.size());
    }

    @Override
    public boolean isHealthy() {
        return records.isHealthy();
    }

    @Override
    public void stop() {
        records.stop();
    }

    @Override
    public boolean isRunning() {
        return records.isRunning();
    }

    /** Start after the Kafka infrastructure beans, before the web server accepts traffic. */
    @Override
    public int getPhase() {
        return SmartLifecycle.DEFAULT_PHASE - 2048;
    }
}
