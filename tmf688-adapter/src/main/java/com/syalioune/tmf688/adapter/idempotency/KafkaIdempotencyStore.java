package com.syalioune.tmf688.adapter.idempotency;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.common.config.TopicConfig;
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
 * Completed requests in a compacted Kafka topic, materialised in memory.
 * <p>
 * Limits, inherent to a log without compare-and-set: running requests are only known to the instance serving them, so
 * two instances receiving the same key at the same moment both execute it (the derived resource ids keep topics and
 * hubs unique, an event is written twice with the same id). Memory holds at most {@code max-entries} keys.
 */
@Component
@ConditionalOnKafkaStorage
class KafkaIdempotencyStore implements IdempotencyStore, SmartLifecycle {

    private record Seen(String fingerprint, Instant createdAt) {
    }

    private static final Logger log = LoggerFactory.getLogger(KafkaIdempotencyStore.class);

    private final Tmf688Properties.Idempotency config;
    private final JsonMapper mapper;
    private final CompactedLog records;
    private final Clock clock = Clock.systemUTC();
    private final Map<String, Seen> running = new ConcurrentHashMap<>();
    /** Insertion ordered, oldest evicted first; guarded by itself. */
    private final Map<String, Seen> completed;

    KafkaIdempotencyStore(KafkaTemplate<String, String> template, ConsumerFactory<String, String> consumerFactory,
                          KafkaAdmin kafkaAdmin, JsonMapper mapper, Tmf688Properties props) {
        this.config = props.idempotency();
        this.mapper = mapper;
        int max = config.maxEntries();
        this.completed = new LinkedHashMap<>() {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Seen> eldest) {
                return size() > max;
            }
        };
        this.records = config.enabled() ? new CompactedLog(template, consumerFactory, kafkaAdmin,
                TopicBuilder.name(config.topic())
                        .partitions(1)
                        .replicas(props.topics().registryReplicationFactor())
                        .config(TopicConfig.CLEANUP_POLICY_CONFIG, "compact,delete")
                        .config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(config.ttl().toMillis()))
                        .build(),
                "tmf688-idempotency", props.topics().registryLoadTimeout(), props.events().publishTimeout(),
                this::apply) : null;
    }

    @Override
    public synchronized Claim claim(String id, String fingerprint, Instant now) {
        Seen done;
        synchronized (completed) {
            done = completed.get(id);
        }
        if (done != null && done.createdAt().plus(config.ttl()).isAfter(now)) {
            return existing(done, fingerprint, State.COMPLETED);
        }
        Seen current = running.get(id);
        if (current != null && current.createdAt().plus(config.claimTimeout()).isAfter(now)) {
            return existing(current, fingerprint, State.IN_PROGRESS);
        }
        running.put(id, new Seen(fingerprint, now));
        return new Claim(State.ACQUIRED, now);
    }

    private static Claim existing(Seen entry, String fingerprint, State state) {
        return new Claim(entry.fingerprint().equals(fingerprint) ? state : State.MISMATCH, entry.createdAt());
    }

    @Override
    public void complete(String id, String fingerprint, Instant createdAt) {
        Seen entry = new Seen(fingerprint, createdAt);
        // Known locally even if the write fails below. Atomic with claim(), which must find the key in one of the maps.
        synchronized (this) {
            synchronized (completed) {
                completed.put(id, entry);
            }
            running.remove(id);
        }
        records.write(id, mapper.writeValueAsString(entry));
    }

    @Override
    public void release(String id) {
        running.remove(id);
    }

    private void apply(String id, String value) {
        synchronized (completed) {
            if (value == null) {
                completed.remove(id);
                return;
            }
            try {
                Seen entry = mapper.readValue(value, Seen.class);
                if (entry.createdAt().plus(config.ttl()).isAfter(clock.instant())) {
                    completed.put(id, entry);
                }
            } catch (JacksonException e) {
                log.warn("Skipping unreadable idempotency record key={}", id, e);
            }
        }
    }

    @Override
    public void start() {
        if (records != null) {
            records.start();
        }
    }

    @Override
    public void stop() {
        if (records != null) {
            records.stop();
        }
    }

    @Override
    public boolean isRunning() {
        return records != null && records.isRunning();
    }

    @Override
    public int getPhase() {
        return SmartLifecycle.DEFAULT_PHASE - 2048;
    }
}
