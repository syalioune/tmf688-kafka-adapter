package com.syalioune.tmf688.adapter.event;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.function.Predicate;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.domain.EventFilter;
import com.syalioune.tmf688.adapter.domain.TmfHeaders;
import com.syalioune.tmf688.adapter.registry.TopicEntry;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Serves GET /topic/{id}/event: reads the tail of each partition with a group-less consumer (no offsets committed,
 * no impact on subscribers), filters on headers and returns the most recent matching events.
 * <p>
 * This is a bounded "recent events" view, not a query engine: at most {@code retrieveScanDepth} records per
 * partition are scanned. Long-term search belongs in a sink (lakehouse, search index).
 */
@Service
public class EventReader {

    private static final Logger log = LoggerFactory.getLogger(EventReader.class);
    private static final Duration POLL = Duration.ofMillis(200);

    private final ConsumerFactory<String, String> consumerFactory;
    private final JsonMapper mapper;
    private final Tmf688Properties.Events config;
    private final Semaphore permits;

    public EventReader(ConsumerFactory<String, String> consumerFactory, JsonMapper mapper, Tmf688Properties props) {
        this.consumerFactory = consumerFactory;
        this.mapper = mapper;
        this.config = props.events();
        this.permits = new Semaphore(config.maxConcurrentReads());
    }

    /** @return the most recent events matching the filter, newest first */
    public List<JsonNode> latest(TopicEntry topic, EventFilter filter, Predicate<JsonNode> attributes, int offset,
                                 int limit) {
        return read(topic, r -> filter.matches(name -> headerValue(r, name)), attributes, offset, limit);
    }

    /** @return the event with this id, if it is still within the scanned tail of the topic */
    public Optional<JsonNode> findById(TopicEntry topic, String id) {
        return read(topic, r -> headerValue(r, TmfHeaders.ID).filter(id::equals).isPresent(), event -> true, 0, 1)
                .stream().findFirst();
    }

    private List<JsonNode> read(TopicEntry topic, Predicate<ConsumerRecord<String, String>> accept,
                                Predicate<JsonNode> attributes, int offset, int limit) {
        // Each read opens a consumer and buffers records, so concurrency is capped.
        if (!permits.tryAcquire()) {
            throw ApiException.busy("Too many concurrent event reads, retry later");
        }
        try {
            return scan(topic, accept, attributes, offset, limit);
        } finally {
            permits.release();
        }
    }

    private List<JsonNode> scan(TopicEntry topic, Predicate<ConsumerRecord<String, String>> accept,
                                Predicate<JsonNode> attributes, int offset, int limit) {
        Properties overrides = new Properties();
        overrides.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        overrides.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1000");
        overrides.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        overrides.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        String suffix = "-" + UUID.randomUUID().toString().substring(0, 8);

        try (Consumer<String, String> c = consumerFactory.createConsumer(null, "tmf688-reader", suffix, overrides)) {
            List<TopicPartition> partitions = c.partitionsFor(topic.kafkaTopic()).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            c.assign(partitions);
            Map<TopicPartition, Long> begin = c.beginningOffsets(partitions);
            Map<TopicPartition, Long> end = c.endOffsets(partitions);
            for (TopicPartition tp : partitions) {
                c.seek(tp, Math.max(begin.get(tp), end.get(tp) - config.retrieveScanDepth()));
            }

            List<ConsumerRecord<String, String>> matches = new ArrayList<>();
            Instant deadline = Instant.now().plus(config.retrieveTimeout());
            while (!caughtUp(c, partitions, end)) {
                if (Instant.now().isAfter(deadline)) {
                    log.warn("Partial event read on {} after {}", topic.kafkaTopic(), config.retrieveTimeout());
                    break;
                }
                for (ConsumerRecord<String, String> r : c.poll(POLL)) {
                    if (r.offset() < end.get(new TopicPartition(r.topic(), r.partition()))
                            && r.value() != null
                            && accept.test(r)) {
                        matches.add(r);
                    }
                }
            }

            return matches.stream()
                    .sorted(Comparator.comparingLong((ConsumerRecord<String, String> r) -> r.timestamp()).reversed())
                    .map(this::parse)
                    .flatMap(Optional::stream)
                    .filter(attributes)
                    .skip(offset)
                    .limit(limit)
                    .toList();
        } catch (KafkaException e) {
            throw ApiException.unavailable("Kafka", e);
        }
    }

    private static boolean caughtUp(Consumer<String, String> c, List<TopicPartition> partitions,
                                    Map<TopicPartition, Long> end) {
        return partitions.stream().allMatch(tp -> c.position(tp) >= end.get(tp));
    }

    private static Optional<String> headerValue(ConsumerRecord<String, String> r, String name) {
        Header h = r.headers().lastHeader(name);
        return h == null || h.value() == null
                ? Optional.empty()
                : Optional.of(new String(h.value(), StandardCharsets.UTF_8));
    }

    private Optional<JsonNode> parse(ConsumerRecord<String, String> r) {
        try {
            return Optional.of(mapper.readTree(r.value()));
        } catch (JacksonException e) {
            log.warn("Skipping non-JSON record {}-{}@{}", r.topic(), r.partition(), r.offset());
            return Optional.empty();
        }
    }
}
