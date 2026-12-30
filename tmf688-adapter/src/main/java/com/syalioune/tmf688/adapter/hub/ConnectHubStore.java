package com.syalioune.tmf688.adapter.hub;

import java.util.Map;
import java.util.Optional;

import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.connect.ConnectClient;
import com.syalioune.tmf688.adapter.storage.ConditionalOnKafkaStorage;

/** Kafka storage: the connector is the hub. No local state, hubs are read back from the Connect cluster. */
@Component
@ConditionalOnKafkaStorage
class ConnectHubStore implements HubStore {

    private final ConnectClient connect;

    ConnectHubStore(ConnectClient connect) {
        this.connect = connect;
    }

    @Override
    public void create(String connectorName, Map<String, String> config) {
        connect.putConnectorConfig(connectorName, config);
    }

    @Override
    public Map<String, Map<String, String>> findAll() {
        return connect.listConnectorConfigs();
    }

    @Override
    public Optional<Map<String, String>> find(String connectorName) {
        return connect.getConnectorConfig(connectorName);
    }

    @Override
    public void delete(String connectorName) {
        connect.deleteConnector(connectorName);
    }
}
