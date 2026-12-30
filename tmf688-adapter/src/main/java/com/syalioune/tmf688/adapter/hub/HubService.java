package com.syalioune.tmf688.adapter.hub;

import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.api.model.Hub;
import com.syalioune.tmf688.adapter.api.model.HubCreate;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.connect.ConnectClient;
import com.syalioune.tmf688.adapter.connect.HttpSinkConfigFactory;
import com.syalioune.tmf688.adapter.connect.HubConnectorKeys;
import com.syalioune.tmf688.adapter.connect.HubSpec;
import com.syalioune.tmf688.adapter.domain.EventFilter;
import com.syalioune.tmf688.adapter.domain.EventQueryParser;
import com.syalioune.tmf688.adapter.registry.TopicEntry;
import com.syalioune.tmf688.adapter.registry.TopicStore;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

/**
 * Hub = one Kafka Connect HTTP sink connector, recorded in a {@link HubStore}. No local state.
 */
@Service
public class HubService {

    private static final Logger log = LoggerFactory.getLogger(HubService.class);

    private final TopicStore topics;
    private final HubStore store;
    private final ConnectClient connect;
    private final HttpSinkConfigFactory configFactory;
    private final CallbackValidator callbackValidator;
    private final ApiPaths paths;
    private final String connectorPrefix;
    private final String notificationTopic;
    private final Tmf688Properties.Tenancy tenancy;
    /** One lock per tenant with a hub quota, so that concurrent subscriptions cannot overshoot it. */
    private final Map<String, Lock> quotaLocks = new ConcurrentHashMap<>();

    public HubService(TopicStore topics, HubStore store, ConnectClient connect, HttpSinkConfigFactory configFactory,
                      CallbackValidator callbackValidator, ApiPaths paths, Tmf688Properties props) {
        this.topics = topics;
        this.store = store;
        this.connect = connect;
        this.configFactory = configFactory;
        this.callbackValidator = callbackValidator;
        this.paths = paths;
        this.connectorPrefix = props.connect().connectorPrefix();
        this.tenancy = props.tenancy();
        this.notificationTopic = props.topics().notificationTopic();
    }

    public Hub create(Tenant tenant, String topicId, HubCreate request) {
        return create(tenant, topicId, request, null);
    }

    /**
     * @param requestedId id derived from an idempotency key, or null. Repeating a request with the same id never
     *                    creates a second connector.
     */
    public Hub create(Tenant tenant, String topicId, HubCreate request, String requestedId) {
        TopicEntry topic = requireTopic(tenant, topicId);
        Map<String, String> metadata = metadata(request);
        String query = effectiveQuery(topic, request);
        EventFilter filter = EventQueryParser.parseHubQuery(query); // 400 on bad query
        String callback = (tenant.enabled()
                ? callbackValidator.validate(request.callback(), tenancy.allowedHosts(tenant.id()))
                : callbackValidator.validate(request.callback())).toString();

        String hubId = requestedId != null ? requestedId : UUID.randomUUID().toString();
        String connectorName = connectorName(tenant, hubId);
        Map<String, String> config = configFactory.build(new HubSpec(hubId, connectorName, topic, callback,
                query, filter, tenant.id(),
                tenant.enabled() ? tenancy.extraConfig(tenant.id()) : Map.of(), metadata));

        if (requestedId != null && store.find(connectorName).isPresent()) {
            store.create(connectorName, config); // retry of an earlier attempt: already counted in the quota
        } else {
            putWithinQuota(tenant, connectorName, config);
        }
        // Only the host is logged: callback paths and query strings often carry listener tokens.
        log.info("Hub {} created on topic {} -> {} (filter: {}, tenant: {})", hubId, topic.name(),
                URI.create(callback).getHost(), filter.criteria(), tenant.id());
        Map<String, String> attributes = new HashMap<>(metadata);
        attributes.put(HubConnectorKeys.CALLBACK, callback);
        attributes.put(HubConnectorKeys.QUERY, query == null ? "" : query);
        return toHub(topicId, hubId, attributes, null);
    }

    /**
     * A hub without a query takes the {@code headerQuery} of its topic, as it is at that moment. The topic's
     * {@code contentQuery} would be the default for the payload, but filtering on the payload is not supported.
     */
    private static String effectiveQuery(TopicEntry topic, HubCreate request) {
        boolean undefined = request.query() == null || request.query().isBlank();
        return undefined && topic != null && topic.headerQuery() != null ? topic.headerQuery() : request.query();
    }

    private static Map<String, String> metadata(HubCreate request) {
        Map<String, String> metadata = new HashMap<>();
        put(metadata, HubConnectorKeys.TYPE, request.type());
        put(metadata, HubConnectorKeys.BASE_TYPE, request.baseType());
        put(metadata, HubConnectorKeys.SCHEMA_LOCATION, request.schemaLocation());
        return metadata;
    }

    private static void put(Map<String, String> metadata, String key, String value) {
        if (value == null || value.isBlank()) {
            return;
        }
        // Stored in the connector config, where Connect expands ${provider:path:key} placeholders.
        if (value.contains("${")) {
            throw ApiException.badRequest("'${' is not allowed in @type, @baseType or @schemaLocation");
        }
        metadata.put(key, value);
    }

    /** The quota holds within one instance; concurrent requests on several instances can exceed it. */
    private void putWithinQuota(Tenant tenant, String connectorName, Map<String, String> config) {
        int quota = tenant.enabled() ? tenancy.maxHubs(tenant.id()) : 0;
        if (quota <= 0) {
            store.create(connectorName, config);
            return;
        }
        Lock lock = quotaLocks.computeIfAbsent(tenant.id(), id -> new ReentrantLock());
        lock.lock();
        try {
            long used = hubConfigs().filter(cfg -> tenant.owns(cfg.get(HubConnectorKeys.TENANT))).count();
            if (used >= quota) {
                throw ApiException.quotaExceeded("The tenant already has " + used + " of " + quota + " hubs");
            }
            store.create(connectorName, config);
        } finally {
            lock.unlock();
        }
    }

    /** The representation returned when the hub was created, for replays of that request. */
    public Hub created(String topicId, String hubId, HubCreate request) {
        Map<String, String> attributes = new HashMap<>(metadata(request));
        attributes.put(HubConnectorKeys.CALLBACK, request.callback().trim());
        TopicEntry topic = topicId == null ? null : topics.findById(topicId).orElse(null);
        String query = effectiveQuery(topic, request);
        attributes.put(HubConnectorKeys.QUERY, query == null ? "" : query);
        return toHub(topicId, hubId, attributes, null);
    }

    public List<Hub> list(Tenant tenant, String topicId) {
        requireTopic(tenant, topicId);
        return topicHubs(topicId)
                .filter(cfg -> tenant.owns(cfg.get(HubConnectorKeys.TENANT)))
                .map(cfg -> toHub(topicId, cfg.get(HubConnectorKeys.HUB_ID), cfg, null))
                .toList();
    }

    public Hub get(Tenant tenant, String topicId, String hubId) {
        requireTopic(tenant, topicId);
        FoundHub hub = require(tenant, topicId, hubId);
        String status = connect.getConnectorState(hub.connectorName()).orElse("UNKNOWN");
        return toHub(topicId, hubId, hub.config(), status);
    }

    public void delete(Tenant tenant, String topicId, String hubId) {
        requireTopic(tenant, topicId);
        store.delete(require(tenant, topicId, hubId).connectorName());
        log.info("Hub {} deleted from topic {}", hubId, topicId == null ? "notifications" : topicId);
    }

    /** Hubs of any tenant: callers check access to the topic first. */
    public boolean hasHubs(String topicId) {
        return topicHubs(topicId).findAny().isPresent();
    }

    private Stream<Map<String, String>> hubConfigs() {
        return store.findAll().entrySet().stream()
                .filter(e -> e.getKey().startsWith(connectorPrefix))
                .map(Map.Entry::getValue);
    }

    private Stream<Map<String, String>> topicHubs(String topicId) {
        return hubConfigs().filter(cfg -> onTopic(cfg, topicId));
    }

    private record FoundHub(String connectorName, Map<String, String> config) {
    }

    private FoundHub require(Tenant tenant, String topicId, String hubId) {
        return find(tenant, topicId, hubId).orElseThrow(() -> ApiException.notFound("Hub", hubId));
    }

    private Optional<FoundHub> find(Tenant tenant, String topicId, String hubId) {
        if (!isUuid(hubId)) {
            return Optional.empty();
        }
        Optional<FoundHub> found = read(tenant, topicId, connectorName(tenant, hubId));
        if (found.isEmpty() && tenant.enabled() && tenant.defaultTenant()) {
            // Created while multi-tenancy was disabled: the name has no tenant part.
            found = read(tenant, topicId, connectorPrefix + hubId);
        }
        return found;
    }

    private Optional<FoundHub> read(Tenant tenant, String topicId, String connectorName) {
        return store.find(connectorName)
                .filter(cfg -> onTopic(cfg, topicId))
                .filter(cfg -> tenant.owns(cfg.get(HubConnectorKeys.TENANT)))
                .map(cfg -> new FoundHub(connectorName, cfg));
    }

    private String connectorName(Tenant tenant, String hubId) {
        return connectorPrefix + (tenant.enabled() ? tenant.id() + "-" : "") + hubId;
    }

    /** API level hubs ({@code topicId == null}) record an empty topic id. */
    private static boolean onTopic(Map<String, String> config, String topicId) {
        return (topicId == null ? "" : topicId).equals(config.get(HubConnectorKeys.TOPIC_ID));
    }

    private TopicEntry requireTopic(Tenant tenant, String topicId) {
        if (topicId == null) {
            return TopicEntry.notifications(notificationTopic);
        }
        return topics.findById(topicId)
                .filter(topic -> tenant.owns(topic.tenant()))
                .orElseThrow(() -> ApiException.notFound("Topic", topicId));
    }

    private Hub toHub(String topicId, String hubId, Map<String, String> config, String status) {
        String query = config.get(HubConnectorKeys.QUERY);
        return new Hub(hubId, paths.hub(topicId, hubId), config.get(HubConnectorKeys.CALLBACK),
                query == null || query.isEmpty() ? null : query, status,
                config.getOrDefault(HubConnectorKeys.TYPE, "Hub"), config.get(HubConnectorKeys.BASE_TYPE),
                config.get(HubConnectorKeys.SCHEMA_LOCATION));
    }

    private static boolean isUuid(String s) {
        try {
            UUID.fromString(s);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
