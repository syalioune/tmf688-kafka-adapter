package com.syalioune.tmf688.adapter.registry;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.Locale;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.api.model.Topic;
import com.syalioune.tmf688.adapter.api.model.TopicCreate;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.domain.EventQueryParser;
import com.syalioune.tmf688.adapter.event.NotificationPublisher;
import com.syalioune.tmf688.adapter.hub.HubService;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

@Service
public class TopicService {

    private static final Logger log = LoggerFactory.getLogger(TopicService.class);

    private final TopicStore registry;
    private final HubService hubs;
    private final KafkaAdmin kafkaAdmin;
    private final ApiPaths paths;
    private final Tmf688Properties.Topics config;
    private final String dlqPrefix;
    private final String idempotencyTopic;
    private final KafkaTopics kafkaTopics;
    private final NotificationPublisher notifications;
    private final Tmf688Properties.Tenancy tenancy;

    public TopicService(TopicStore registry, HubService hubs, KafkaAdmin kafkaAdmin, KafkaTopics kafkaTopics,
                        ApiPaths paths, NotificationPublisher notifications, Tmf688Properties props) {
        this.notifications = notifications;
        this.kafkaTopics = kafkaTopics;
        this.tenancy = props.tenancy();
        this.registry = registry;
        this.hubs = hubs;
        this.kafkaAdmin = kafkaAdmin;
        this.paths = paths;
        this.config = props.topics();
        this.dlqPrefix = props.connect().dlqPrefix();
        this.idempotencyTopic = props.idempotency().topic();
    }

    public Topic create(Tenant tenant, TopicCreate request) {
        return create(tenant, request, null);
    }

    /**
     * Synchronised so that name uniqueness holds within one instance. With Kafka storage two instances creating the
     * same name at the same moment can still both succeed (no compare-and-set); PostgreSQL rejects the second one.
     *
     * @param requestedId id derived from an idempotency key, or null. A topic that already has this id was created
     *                    by an earlier attempt of the same request and is returned as is.
     */
    public synchronized Topic create(Tenant tenant, TopicCreate request, String requestedId) {
        String name = request.name().trim();
        if (requestedId != null) {
            var earlier = registry.findById(requestedId)
                    .filter(topic -> tenant.owns(topic.tenant()) && topic.name().equals(name));
            if (earlier.isPresent()) {
                return toApi(earlier.get());
            }
        }
        List<TopicEntry> own = visible(tenant);
        if (own.stream().anyMatch(topic -> topic.name().equals(name))) {
            throw ApiException.conflict("Topic '" + name + "' already exists");
        }
        String kafkaTopic = config.kafkaPrefix() + slug(name);
        if (Stream.of(request.type(), request.baseType(), request.schemaLocation())
                .anyMatch(value -> value != null && value.contains("${"))) {
            throw ApiException.badRequest("'${' is not allowed in @type, @baseType or @schemaLocation");
        }
        if (kafkaTopic.equals(config.registryTopic()) || kafkaTopic.equals(idempotencyTopic)
                || kafkaTopic.equals(config.notificationTopic())
                || kafkaTopic.startsWith(dlqPrefix)) {
            throw ApiException.badRequest("Topic name '" + name + "' is reserved");
        }
        if (registry.kafkaTopicInUse(kafkaTopic)) {
            // With tenancy the other topic may belong to someone else: say nothing about it.
            throw tenant.enabled() ? unavailableName(name) : ApiException.conflict("Topic name '" + name
                    + "' maps to Kafka topic '" + kafkaTopic + "' which is already used by another topic");
        }
        int quota = tenant.enabled() ? tenancy.maxTopics(tenant.id()) : 0;
        if (quota > 0 && own.size() >= quota) {
            throw ApiException.quotaExceeded("The tenant already has " + own.size() + " of " + quota + " topics");
        }
        checkHeaderQuery(request.headerQuery());
        createKafkaTopic(tenant, name, kafkaTopic);

        String id = requestedId != null ? requestedId : UUID.randomUUID().toString();
        TopicEntry entry = new TopicEntry(id, name, request.contentQuery(),
                request.headerQuery(), kafkaTopic, Instant.now(), tenant.id(), null,
                request.type(), request.baseType(), request.schemaLocation());
        try {
            registry.save(entry);
        } catch (TopicStore.DuplicateTopicException e) {
            // Another instance took the name between the check above and this insert.
            throw tenant.enabled() ? unavailableName(name) : ApiException.conflict("Topic '" + name + "' already exists");
        }
        log.info("Topic {} '{}' created on Kafka topic {} (tenant: {})", entry.id(), name, kafkaTopic, tenant.id());
        notifications.topicCreated(toApi(entry), entry.tenant());
        return toApi(entry);
    }

    /** It becomes the query of hubs that give none, so it must be one a hub accepts. */
    private static void checkHeaderQuery(String headerQuery) {
        try {
            EventQueryParser.parseHubQuery(headerQuery);
        } catch (EventQueryParser.InvalidQueryException e) {
            throw ApiException.badRequest("headerQuery: " + e.getMessage());
        }
    }

    /**
     * With tenancy, an existing Kafka topic still holds events, so only their owner may reuse it. Data left by a topic
     * without a recorded owner belongs to the default tenant.
     */
    private void createKafkaTopic(Tenant tenant, String name, String kafkaTopic) {
        NewTopic topic = TopicBuilder.name(kafkaTopic)
                .partitions(config.partitions())
                .replicas(config.replicationFactor())
                .build();
        if (!tenant.enabled()) {
            try {
                kafkaAdmin.createOrModifyTopics(topic);
            } catch (KafkaException e) {
                throw ApiException.unavailable("Kafka", e);
            }
        } else if (!kafkaTopics.createIfAbsent(topic)) {
            Set<String> owners = registry.retiredOwners(kafkaTopic);
            if (owners.isEmpty() ? !tenant.defaultTenant() : !owners.equals(Set.of(tenant.id()))) {
                throw unavailableName(name);
            }
        }
    }

    private static ApiException unavailableName(String name) {
        return ApiException.conflict("Topic name '" + name + "' is not available");
    }

    /** The representation returned when the topic was created, for replays of that request. */
    public Topic created(String id, TopicCreate request) {
        return topic(id, request.name().trim(), request.contentQuery(), request.headerQuery(), request.type(),
                request.baseType(), request.schemaLocation());
    }

    public Topic get(Tenant tenant, String id) {
        return toApi(require(tenant, id));
    }

    /** @return the topic, or 404 when it does not exist or belongs to another tenant */
    public TopicEntry require(Tenant tenant, String id) {
        return registry.findById(id)
                .filter(topic -> tenant.owns(topic.tenant()))
                .orElseThrow(() -> ApiException.notFound("Topic", id));
    }

    private List<TopicEntry> visible(Tenant tenant) {
        return registry.findAll().stream().filter(topic -> tenant.owns(topic.tenant())).toList();
    }

    public List<Topic> list(Tenant tenant) {
        return visible(tenant).stream()
                .map(this::toApi)
                .toList();
    }

    public void delete(Tenant tenant, String id) {
        TopicEntry entry = require(tenant, id);
        if (hubs.hasHubs(id)) {
            throw ApiException.conflict("Topic '" + entry.name() + "' still has hubs; delete them first");
        }
        if (config.deleteKafkaTopic()) {
            // Data first: if this fails the topic stays listed with its owner, and the request can be retried.
            kafkaTopics.delete(entry.kafkaTopic());
            registry.delete(id);
        } else if (tenant.enabled()) {
            registry.retire(entry, tenant.id());
        } else {
            registry.delete(id);
        }
        log.info("Topic {} '{}' deleted", id, entry.name());
        notifications.topicDeleted(toApi(entry), entry.tenant());
    }

    private Topic toApi(TopicEntry e) {
        return topic(e.id(), e.name(), e.contentQuery(), e.headerQuery(), e.type(), e.baseType(), e.schemaLocation());
    }

    private Topic topic(String id, String name, String contentQuery, String headerQuery, String type,
                        String baseType, String schemaLocation) {
        return new Topic(id, paths.topic(id), name, contentQuery, headerQuery,
                type == null || type.isBlank() ? "Topic" : type, baseType, schemaLocation);
    }

    static String slug(String name) {
        String s = name.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9._-]+", "-").replaceAll("(^-+|-+$)", "");
        return s.isEmpty() ? "topic" : s;
    }
}
