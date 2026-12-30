package com.syalioune.tmf688.adapter.hub;

import java.util.Map;
import java.util.Optional;

/**
 * Where hubs are recorded. Delivery is always done by one Kafka Connect connector per hub; configs returned here hold
 * at least the {@code tmf688.hub.*} keys of {@link com.syalioune.tmf688.adapter.connect.HubConnectorKeys}.
 */
public interface HubStore {

    /** Records the hub and creates its connector. Safe to repeat with the same name and config. */
    void create(String connectorName, Map<String, String> config);

    /** @return every hub, by connector name */
    Map<String, Map<String, String>> findAll();

    Optional<Map<String, String>> find(String connectorName);

    /** Removes the hub and its connector. */
    void delete(String connectorName);
}
