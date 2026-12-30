package com.syalioune.tmf688.adapter.event;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.syalioune.tmf688.adapter.api.model.Topic;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.domain.TmfHeaders;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;


/**
 * Writes the TMF688 topic notifications to the notification topic, from which the API level hubs are fed.
 * <p>
 * Best effort: the topic operation has already succeeded, so a failure here is logged and never fails the request.
 */
@Service
public class NotificationPublisher {

    private static final Logger log = LoggerFactory.getLogger(NotificationPublisher.class);

    private final KafkaTemplate<String, String> template;
    private final JsonMapper mapper;
    private final EventPublisher events;
    private final String kafkaTopic;
    private final Tmf688Properties.Tenancy tenancy;

    public NotificationPublisher(KafkaTemplate<String, String> template, JsonMapper mapper, EventPublisher events,
                                 Tmf688Properties props) {
        this.template = template;
        this.mapper = mapper;
        this.events = events;
        this.kafkaTopic = props.topics().notificationTopic();
        this.tenancy = props.tenancy();
    }

    /** @param owner tenant owning the topic, may be null */
    public void topicCreated(Topic topic, String owner) {
        publish("TopicCreateEvent", topic, owner);
    }

    public void topicDeleted(Topic topic, String owner) {
        publish("TopicDeleteEvent", topic, owner);
    }

    private void publish(String eventType, Topic topic, String owner) {
        try {
            String id = UUID.randomUUID().toString();
            String now = DateTimeFormatter.ISO_OFFSET_DATE_TIME
                    .format(Instant.now().truncatedTo(ChronoUnit.MILLIS).atOffset(ZoneOffset.UTC));
            ObjectNode notification = mapper.createObjectNode()
                    .put("id", id)
                    .put("eventId", id)
                    .put("eventTime", now)
                    .put("eventType", eventType)
                    .put("timeOcurred", now)
                    .put("@type", eventType);
            notification.putObject("event").set("topic", mapper.valueToTree(topic));

            var headers = events.headers(notification, eventType, id);
            if (tenancy.enabled()) {
                String tenant = owner != null ? owner : tenancy.defaultTenant();
                headers.add(new RecordHeader(TmfHeaders.TENANT, tenant.getBytes(StandardCharsets.UTF_8)));
            }
            // Keyed by topic, so that create and delete of one topic stay in order.
            template.send(new ProducerRecord<>(kafkaTopic, null, topic.id(),
                            mapper.writeValueAsString(notification), headers))
                    .whenComplete((result, failure) -> {
                        if (failure != null) {
                            log.warn("{} of topic {} was not published", eventType, topic.id(), failure);
                        }
                    });
        } catch (RuntimeException e) {
            log.warn("{} of topic {} was not published", eventType, topic.id(), e);
        }
    }
}
