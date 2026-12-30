package com.syalioune.tmf688.adapter.event;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.domain.FilterField;
import com.syalioune.tmf688.adapter.domain.TmfHeaders;
import com.syalioune.tmf688.adapter.registry.TopicEntry;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Publishes TMF688 Events to the Kafka topic backing a TMF Topic.
 * <p>
 * The Event is passed through as a JSON tree (lossless: unknown/extension attributes are kept), enriched with the
 * server-side attributes, and the filterable attributes are copied to record headers so that hub connectors and
 * GET /event can filter without parsing the payload.
 */
@Service
public class EventPublisher {

    private static final DateTimeFormatter ISO = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

    private final KafkaTemplate<String, String> template;
    private final JsonMapper mapper;
    private final ApiPaths paths;
    private final Tmf688Properties.Events config;

    public EventPublisher(KafkaTemplate<String, String> template, JsonMapper mapper, ApiPaths paths,
                          Tmf688Properties props) {
        this.template = template;
        this.mapper = mapper;
        this.paths = paths;
        this.config = props.events();
    }

    public ObjectNode publish(TopicEntry topic, JsonNode body) {
        return publish(topic, body, null, Instant.now());
    }

    /**
     * @param fallbackId id of the event when the client gave none, null for a random one
     * @param at         value of the server side {@code eventTime}
     */
    public ObjectNode publish(TopicEntry topic, JsonNode body, String fallbackId, Instant at) {
        ObjectNode event = prepare(topic, body, fallbackId, at);
        send(topic, event);
        return event;
    }

    /** Validates and completes the event without writing it. Same arguments, same result. */
    public ObjectNode prepare(TopicEntry topic, JsonNode body, String fallbackId, Instant at) {
        if (!(body instanceof ObjectNode event)) {
            throw ApiException.badRequest("Event must be a JSON object");
        }
        EventJson.scalar(event, "eventType")
                .orElseThrow(() -> ApiException.badRequest("eventType is mandatory"));
        JsonNode payload = event.get("event");
        if (payload == null || !payload.isObject()) {
            throw ApiException.badRequest("event (the payload object) is mandatory");
        }

        EventConformance.check(event);

        enrich(topic, event, fallbackId, at);
        return event;
    }

    private void send(TopicEntry topic, ObjectNode event) {
        String eventType = EventJson.scalar(event, "eventType").orElseThrow();
        String eventId = event.get("eventId").asString();
        String key = EventJson.scalar(event, "correlationId").orElse(eventId);
        String json = mapper.writeValueAsString(event);

        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic.kafkaTopic(), null, key, json, headers(event, eventType, eventId));
        try {
            template.send(record).get(config.publishTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ApiException.unavailable("Kafka", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RecordTooLargeException) {
                throw ApiException.tooLarge("Event is larger than Kafka accepts", e);
            }
            throw ApiException.unavailable("Kafka", e);
        } catch (TimeoutException | KafkaException | org.apache.kafka.common.KafkaException e) {
            // send() throws synchronously when metadata or buffer space is not available within max.block.ms
            throw ApiException.unavailable("Kafka", e);
        }
    }

    /** Server-owned attributes. Client-supplied ids/times are kept when present (idempotent replays). */
    void enrich(TopicEntry topic, ObjectNode event, String fallbackId, Instant at) {
        String now = OffsetDateTime.ofInstant(at, ZoneOffset.UTC).truncatedTo(ChronoUnit.MILLIS).format(ISO);
        String id = EventJson.scalar(event, "id")
                .or(() -> EventJson.scalar(event, "eventId"))
                .orElseGet(() -> fallbackId != null ? fallbackId : UUID.randomUUID().toString());
        event.put("id", id);
        if (EventJson.scalar(event, "eventId").isEmpty()) {
            event.put("eventId", id);
        }
        if (EventJson.scalar(event, "eventTime").isEmpty()) {
            event.put("eventTime", now);
        }
        // TMF688 v4 spells it "timeOcurred"; accept the corrected spelling as input too.
        if (EventJson.scalar(event, "timeOcurred").isEmpty()) {
            event.put("timeOcurred", EventJson.scalar(event, "timeOccurred")
                    .orElseGet(() -> event.get("eventTime").asString()));
        }
        event.put("href", paths.event(topic.id(), id));
        if (EventJson.scalar(event, "@type").isEmpty()) {
            event.put("@type", "Event");
        }
    }

    List<Header> headers(ObjectNode event, String eventType, String eventId) {
        List<Header> headers = new ArrayList<>();
        for (FilterField f : FilterField.values()) {
            EventJson.scalar(event, f.attribute()).ifPresent(v -> headers.add(header(f.header(), v)));
        }
        headers.add(header(TmfHeaders.ID, event.get("id").asString()));
        headers.add(header(TmfHeaders.EVENT_ID, eventId));
        // CloudEvents binary mode, for non-TMF consumers of the same topic
        headers.add(header(TmfHeaders.CE_SPECVERSION, "1.0"));
        headers.add(header(TmfHeaders.CE_ID, eventId));
        headers.add(header(TmfHeaders.CE_TYPE, eventType));
        headers.add(header(TmfHeaders.CE_SOURCE, config.cloudEventsSource()));
        headers.add(header(TmfHeaders.CE_TIME, event.get("eventTime").asString()));
        headers.add(header(TmfHeaders.CONTENT_TYPE, "application/json"));
        return headers;
    }

    private static Header header(String name, String value) {
        return new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
