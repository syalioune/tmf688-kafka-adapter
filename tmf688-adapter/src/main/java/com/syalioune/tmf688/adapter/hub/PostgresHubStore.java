package com.syalioune.tmf688.adapter.hub;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.connect.ConnectClient;
import com.syalioune.tmf688.adapter.connect.HubConnectorKeys;
import com.syalioune.tmf688.adapter.storage.ConditionalOnPostgresStorage;
import com.syalioune.tmf688.adapter.storage.Database;

/**
 * PostgreSQL storage: the row is the hub, the connector is derived from it.
 * <p>
 * There is no transaction spanning the database and Connect, so the intent is recorded first and
 * {@link PostgresMaintenance} finishes whatever was interrupted:
 * <ul>
 * <li>{@code PENDING} → {@code ACTIVE} once the connector is accepted; a request that did not succeed leaves no hub
 * ({@code FAILED}, then removed with its connector);</li>
 * <li>{@code DELETING} until the connector is gone, then the row is removed.</li>
 * </ul>
 * Only the TMF attributes are stored: connector settings, credentials included, stay in the adapter configuration.
 */
@Component
@ConditionalOnPostgresStorage
class PostgresHubStore implements HubStore {

    /** A recorded hub. */
    record Row(String connectorName, String hubId, String topicId, String tenant, String callback, String query,
               String state, String type, String baseType, String schemaLocation) {

        /** The optional TMF attributes, as connector keys. */
        Map<String, String> metadata() {
            Map<String, String> metadata = new LinkedHashMap<>();
            if (type != null) {
                metadata.put(HubConnectorKeys.TYPE, type);
            }
            if (baseType != null) {
                metadata.put(HubConnectorKeys.BASE_TYPE, baseType);
            }
            if (schemaLocation != null) {
                metadata.put(HubConnectorKeys.SCHEMA_LOCATION, schemaLocation);
            }
            return metadata;
        }

        Map<String, String> config() {
            Map<String, String> config = new LinkedHashMap<>();
            config.put(HubConnectorKeys.HUB_ID, hubId);
            config.put(HubConnectorKeys.TOPIC_ID, topicId);
            config.put(HubConnectorKeys.CALLBACK, callback);
            config.put(HubConnectorKeys.QUERY, query == null ? "" : query);
            if (tenant != null) {
                config.put(HubConnectorKeys.TENANT, tenant);
            }
            config.putAll(metadata());
            return config;
        }
    }

    private static final Logger log = LoggerFactory.getLogger(PostgresHubStore.class);
    /** Hubs the API shows: pending ones were not acknowledged yet, failed ones never will be. */
    private static final String VISIBLE = "SELECT * FROM tmf688_hub WHERE state IN ('ACTIVE', 'DELETING')";

    private final Database database;
    private final ConnectClient connect;

    PostgresHubStore(Database database, ConnectClient connect) {
        this.database = database;
        this.connect = connect;
    }

    @Override
    public void create(String connectorName, Map<String, String> config) {
        int claimed = database.jdbc().sql("""
                        INSERT INTO tmf688_hub
                            (connector_name, hub_id, topic_id, tenant, callback, query, state, updated_at,
                             entity_type, base_type, schema_location)
                        VALUES (:name, :hubId, :topicId, :tenant, :callback, :query, 'PENDING', now(),
                             :type, :baseType, :schemaLocation)
                        ON CONFLICT (connector_name) DO UPDATE SET topic_id = excluded.topic_id,
                            callback = excluded.callback, query = excluded.query, state = 'PENDING', updated_at = now(),
                            entity_type = excluded.entity_type, base_type = excluded.base_type,
                            schema_location = excluded.schema_location
                        WHERE tmf688_hub.state IN ('PENDING', 'FAILED')
                        """)
                .param("name", connectorName)
                .param("hubId", config.get(HubConnectorKeys.HUB_ID))
                .param("topicId", config.get(HubConnectorKeys.TOPIC_ID))
                .param("tenant", config.get(HubConnectorKeys.TENANT))
                .param("callback", config.get(HubConnectorKeys.CALLBACK))
                .param("query", config.get(HubConnectorKeys.QUERY))
                .param("type", config.get(HubConnectorKeys.TYPE))
                .param("baseType", config.get(HubConnectorKeys.BASE_TYPE))
                .param("schemaLocation", config.get(HubConnectorKeys.SCHEMA_LOCATION))
                .update();
        if (claimed == 0) {
            if (state(connectorName).filter("ACTIVE"::equals).isPresent()) {
                return; // an earlier attempt of the same request succeeded
            }
            throw ApiException.conflict("The hub is being deleted");
        }
        try {
            connect.putConnectorConfig(connectorName, config);
        } catch (RuntimeException e) {
            abandon(connectorName);
            throw e;
        }
        if (setState(connectorName, "ACTIVE", "PENDING") == 0) {
            // Took longer than pending-timeout and was given up meanwhile.
            abandon(connectorName);
            throw ApiException.unavailable("Kafka Connect", null);
        }
    }

    /** Best effort: whatever fails here is retried by the maintenance loop. */
    private void abandon(String connectorName) {
        try {
            setState(connectorName, "FAILED", "PENDING");
            connect.deleteConnector(connectorName);
            remove(connectorName, "FAILED");
        } catch (RuntimeException e) {
            log.warn("Could not clean up {} yet", connectorName, e);
        }
    }

    @Override
    public Map<String, Map<String, String>> findAll() {
        Map<String, Map<String, String>> result = new LinkedHashMap<>();
        database.jdbc().sql(VISIBLE + " ORDER BY updated_at, connector_name").query(PostgresHubStore::row).list()
                .forEach(row -> result.put(row.connectorName(), row.config()));
        return result;
    }

    @Override
    public Optional<Map<String, String>> find(String connectorName) {
        return database.jdbc().sql(VISIBLE + " AND connector_name = ?").param(connectorName)
                .query(PostgresHubStore::row).optional().map(Row::config);
    }

    @Override
    public void delete(String connectorName) {
        // Waits for a maintenance pass working on the row, so a connector it recreates is deleted below.
        database.jdbc().sql("UPDATE tmf688_hub SET state = 'DELETING', updated_at = now() WHERE connector_name = ?")
                .param(connectorName).update();
        connect.deleteConnector(connectorName);
        remove(connectorName, "DELETING");
    }

    // ---------------------------------------------------------------- used by maintenance

    void expirePending(Duration timeout) {
        database.jdbc().sql("UPDATE tmf688_hub SET state = 'FAILED', updated_at = now() "
                        + "WHERE state = 'PENDING' AND updated_at < now() - make_interval(secs => ?)")
                .param((double) timeout.toSeconds())
                .update();
    }

    List<Row> rows() {
        return database.jdbc().sql("SELECT * FROM tmf688_hub").query(PostgresHubStore::row).list();
    }

    /** Locks the row for the current transaction; empty when it is gone or another instance holds it. */
    Optional<Row> lock(String connectorName) {
        return database.jdbc().sql("SELECT * FROM tmf688_hub WHERE connector_name = ? FOR UPDATE SKIP LOCKED")
                .param(connectorName).query(PostgresHubStore::row).optional();
    }

    void remove(String connectorName, String state) {
        database.jdbc().sql("DELETE FROM tmf688_hub WHERE connector_name = ? AND state = ?")
                .param(connectorName).param(state).update();
    }

    private Optional<String> state(String connectorName) {
        return database.jdbc().sql("SELECT state FROM tmf688_hub WHERE connector_name = ?").param(connectorName)
                .query(String.class).optional();
    }

    private int setState(String connectorName, String state, String expected) {
        return database.jdbc().sql("UPDATE tmf688_hub SET state = ?, updated_at = now() "
                        + "WHERE connector_name = ? AND state = ?")
                .param(state).param(connectorName).param(expected).update();
    }

    private static Row row(ResultSet rs, int index) throws SQLException {
        return new Row(rs.getString("connector_name"), rs.getString("hub_id"), rs.getString("topic_id"),
                rs.getString("tenant"), rs.getString("callback"), rs.getString("query"), rs.getString("state"),
                rs.getString("entity_type"), rs.getString("base_type"), rs.getString("schema_location"));
    }
}
