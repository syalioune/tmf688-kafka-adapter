package com.syalioune.tmf688.adapter.connect;

import java.util.Map;

import com.syalioune.tmf688.adapter.domain.EventFilter;
import com.syalioune.tmf688.adapter.registry.TopicEntry;

/**
 * Everything needed to render the connector config of one hub.
 *
 * @param tenant      owner of the hub, null when multi-tenancy is disabled
 * @param extraConfig settings specific to the tenant, merged over the global extra config
 */
public record HubSpec(
        String hubId,
        String connectorName,
        TopicEntry topic,
        String callback,
        String query,
        EventFilter filter,
        String tenant,
        Map<String, String> extraConfig,
        /* Further connector keys describing the hub, written with the other metadata. */
        Map<String, String> metadata) {

    public HubSpec(String hubId, String connectorName, TopicEntry topic, String callback, String query,
                   EventFilter filter, String tenant, Map<String, String> extraConfig) {
        this(hubId, connectorName, topic, callback, query, filter, tenant, extraConfig, Map.of());
    }

    public HubSpec(String hubId, String connectorName, TopicEntry topic, String callback, String query,
                   EventFilter filter) {
        this(hubId, connectorName, topic, callback, query, filter, null, Map.of());
    }
}
