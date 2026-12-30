package com.syalioune.tmf688.adapter.registry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.syalioune.tmf688.adapter.storage.Database;

class PostgresTopicStoreIT {

    @Test
    void keepsOneLiveTopicPerNameAndRemembersWhoOwnedDeletedOnes() {
        try (PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine")) {
            postgres.start();
            var dataSource = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(),
                    postgres.getPassword());
            var schema = new ResourceDatabasePopulator(new ClassPathResource("tmf688-postgres.sql"));
            schema.execute(dataSource);
            schema.execute(dataSource); // applied at every startup
            TopicStore store = new PostgresTopicStore(new Database(JdbcClient.create(dataSource),
                    new TransactionTemplate(new DataSourceTransactionManager(dataSource))));
            Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            var first = new TopicEntry("1", "orders", "q", null, "tmf688.orders", now, "acme", null);

            store.save(first);
            assertThat(store.findById("1")).contains(first);
            assertThat(store.findAll()).containsExactly(first);
            assertThat(store.kafkaTopicInUse("tmf688.orders")).isTrue();
            assertThatThrownBy(() -> store.save(new TopicEntry("2", "orders", null, null, "tmf688.orders", now)))
                    .isInstanceOf(TopicStore.DuplicateTopicException.class);

            store.retire(first, "acme");
            assertThat(store.findById("1")).isEmpty();
            assertThat(store.kafkaTopicInUse("tmf688.orders")).isFalse();
            assertThat(store.retiredOwners("tmf688.orders")).containsExactly("acme");

            store.save(new TopicEntry("2", "orders", null, null, "tmf688.orders", now));
            store.delete("2");
            assertThat(store.findAll()).isEmpty();
            assertThat(store.isHealthy()).isTrue();
        }
    }
}
