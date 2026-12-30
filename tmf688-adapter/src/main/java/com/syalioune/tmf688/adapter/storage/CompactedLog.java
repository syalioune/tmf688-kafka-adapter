package com.syalioune.tmf688.adapter.storage;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;

import com.syalioune.tmf688.adapter.api.ApiException;

/**
 * A compacted Kafka topic used as a key/value store.
 * <p>
 * A virtual thread tails it from the beginning (no consumer group, no committed offsets) and hands every record to
 * {@code apply}. {@link #start()} blocks until the reader has caught up with the end offsets, so callers never see a
 * partial view. Writes are synchronous; the writer is expected to apply them locally right away.
 */
public final class CompactedLog {

    private static final Logger log = LoggerFactory.getLogger(CompactedLog.class);
    private static final Duration POLL = Duration.ofMillis(500);
    private static final Duration RESTART_BACKOFF = Duration.ofSeconds(5);
    private static final Duration METADATA_BACKOFF = Duration.ofMillis(100);

    private final KafkaTemplate<String, String> template;
    private final ConsumerFactory<String, String> consumerFactory;
    private final KafkaAdmin kafkaAdmin;
    private final NewTopic topic;
    private final String readerName;
    private final Duration loadTimeout;
    private final Duration writeTimeout;
    private final BiConsumer<String, String> apply;

    private volatile boolean running;
    private volatile boolean healthy;
    private volatile Consumer<String, String> consumer;
    private volatile Throwable readerFailure;
    private Thread reader;

    /** @param apply receives key and value of every record, a null value being a tombstone */
    public CompactedLog(KafkaTemplate<String, String> template, ConsumerFactory<String, String> consumerFactory,
                        KafkaAdmin kafkaAdmin, NewTopic topic, String readerName, Duration loadTimeout,
                        Duration writeTimeout, BiConsumer<String, String> apply) {
        this.template = template;
        this.consumerFactory = consumerFactory;
        this.kafkaAdmin = kafkaAdmin;
        this.topic = topic;
        this.readerName = readerName;
        this.loadTimeout = loadTimeout;
        this.writeTimeout = writeTimeout;
        this.apply = apply;
    }

    public void write(String key, String value) {
        try {
            template.send(topic.name(), key, value).get(writeTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ApiException.unavailable("Kafka", e);
        } catch (ExecutionException | TimeoutException | org.springframework.kafka.KafkaException
                 | org.apache.kafka.common.KafkaException e) {
            throw ApiException.unavailable("Kafka", e);
        }
    }

    public void start() {
        kafkaAdmin.createOrModifyTopics(topic);

        CountDownLatch loaded = new CountDownLatch(1);
        running = true;
        reader = Thread.ofVirtual().name(readerName).start(() -> run(loaded));
        try {
            if (!loaded.await(loadTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                stop();
                throw new IllegalStateException(topic.name() + " not loaded within " + loadTimeout);
            }
            if (readerFailure != null) {
                running = false;
                throw new IllegalStateException(topic.name() + " reader failed during startup", readerFailure);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while loading " + topic.name(), e);
        }
    }

    private void run(CountDownLatch loaded) {
        Map<TopicPartition, Long> resumeFrom = new HashMap<>();
        while (running) {
            try {
                tail(loaded, resumeFrom);
            } catch (WakeupException e) {
                if (running) {
                    log.error("{} reader woken up unexpectedly", topic.name(), e);
                }
            } catch (RuntimeException e) {
                healthy = false;
                if (loaded.getCount() > 0) {
                    log.error("{} reader failed during startup", topic.name(), e);
                    readerFailure = e;
                    break;
                }
                log.error("{} reader failed, restarting in {}", topic.name(), RESTART_BACKOFF, e);
                sleep(RESTART_BACKOFF);
            }
        }
        healthy = false;
        loaded.countDown(); // unblock start() immediately if the reader died before catching up
    }

    /** Consumes until stopped. A restarted reader resumes where the failed one stopped. */
    private void tail(CountDownLatch loaded, Map<TopicPartition, Long> resumeFrom) {
        Properties overrides = new Properties();
        overrides.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        overrides.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        overrides.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (Consumer<String, String> c = consumerFactory.createConsumer(null, readerName, null, overrides)) {
            this.consumer = c;
            List<TopicPartition> partitions = partitions(c);
            if (partitions.isEmpty()) {
                return; // stopped while waiting
            }
            c.assign(partitions);
            for (TopicPartition tp : partitions) {
                Long offset = resumeFrom.get(tp);
                if (offset == null) {
                    c.seekToBeginning(List.of(tp));
                } else {
                    c.seek(tp, offset);
                }
            }
            Map<TopicPartition, Long> endAtStart = c.endOffsets(partitions);

            while (running) {
                for (ConsumerRecord<String, String> r : c.poll(POLL)) {
                    if (r.key() != null) {
                        apply.accept(r.key(), r.value());
                    }
                    resumeFrom.put(new TopicPartition(r.topic(), r.partition()), r.offset() + 1);
                }
                if (!healthy && partitions.stream().allMatch(tp -> c.position(tp) >= endAtStart.get(tp))) {
                    healthy = true;
                    loaded.countDown();
                }
            }
        } finally {
            this.consumer = null;
        }
    }

    /** The metadata of a topic that was just created may take a moment to reach the broker that is asked. */
    private List<TopicPartition> partitions(Consumer<String, String> c) {
        while (running) {
            var found = c.partitionsFor(topic.name());
            if (found != null && !found.isEmpty()) {
                return found.stream().map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            }
            sleep(METADATA_BACKOFF);
        }
        return List.of();
    }

    private void sleep(Duration duration) {
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }

    /** @return true while the reader is alive and has caught up */
    public boolean isHealthy() {
        return healthy;
    }

    public boolean isRunning() {
        return running;
    }

    public void stop() {
        running = false;
        Consumer<String, String> c = consumer;
        if (c != null) {
            c.wakeup();
        }
        if (reader != null) {
            try {
                reader.join(Duration.ofSeconds(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
