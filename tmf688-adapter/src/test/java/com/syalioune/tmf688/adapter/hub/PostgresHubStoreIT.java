package com.syalioune.tmf688.adapter.hub;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import java.util.Map;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.connect.ConnectClient;
import com.syalioune.tmf688.adapter.connect.HubConnectorKeys;
import com.syalioune.tmf688.adapter.storage.Database;

/** What the hub table looks like when Kafka Connect fails half way. */
class PostgresHubStoreIT {

    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");
    static Database database;

    private final ConnectClient connect = mock(ConnectClient.class);
    private final PostgresHubStore store = new PostgresHubStore(database, connect);

    @BeforeAll
    static void start() {
        POSTGRES.start();
        DataSource dataSource = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword());
        new ResourceDatabasePopulator(new ClassPathResource("tmf688-postgres.sql")).execute(dataSource);
        database = new Database(JdbcClient.create(dataSource),
                new TransactionTemplate(new DataSourceTransactionManager(dataSource)));
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        database.jdbc().sql("DELETE FROM tmf688_hub").update();
    }

    private static Map<String, String> config() {
        return Map.of(HubConnectorKeys.HUB_ID, "h", HubConnectorKeys.TOPIC_ID, "t",
                HubConnectorKeys.CALLBACK, "https://a.example.com", HubConnectorKeys.QUERY, "");
    }

    @Test
    void aRejectedHubLeavesNothingBehind() {
        doThrow(ApiException.badGateway("Kafka Connect", "nope", null)).when(connect)
                .putConnectorConfig(anyString(), any());

        assertThatThrownBy(() -> store.create("c", config())).isInstanceOf(ApiException.class);

        assertThat(store.rows()).isEmpty();
    }

    @Test
    void aFailedCreationStaysHiddenUntilCleanedUpAndCanBeRetried() {
        doThrow(ApiException.unavailable("Kafka Connect", null)).when(connect).putConnectorConfig(anyString(), any());
        doThrow(ApiException.unavailable("Kafka Connect", null)).when(connect).deleteConnector("c");
        assertThatThrownBy(() -> store.create("c", config())).isInstanceOf(ApiException.class);

        assertThat(store.findAll()).isEmpty();
        assertThat(store.rows()).extracting(PostgresHubStore.Row::state).containsExactly("FAILED");

        doNothing().when(connect).putConnectorConfig(anyString(), any());
        store.create("c", config());
        store.create("c", config());

        assertThat(store.rows()).extracting(PostgresHubStore.Row::state).containsExactly("ACTIVE");
    }

    @Test
    void anUnfinishedDeletionIsRemembered() {
        store.create("c", config());
        doThrow(ApiException.unavailable("Kafka Connect", null)).when(connect).deleteConnector("c");

        assertThatThrownBy(() -> store.delete("c")).isInstanceOf(ApiException.class);

        assertThat(store.rows()).extracting(PostgresHubStore.Row::state).containsExactly("DELETING");
        assertThatThrownBy(() -> store.create("c", config())).hasMessageContaining("being deleted");
    }
}
