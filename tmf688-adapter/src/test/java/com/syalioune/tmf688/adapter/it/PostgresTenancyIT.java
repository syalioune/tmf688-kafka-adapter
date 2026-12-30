package com.syalioune.tmf688.adapter.it;

import org.junit.jupiter.api.AfterAll;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Tenant isolation with PostgreSQL storage. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PostgresTenancyIT extends AbstractTenancyIT {

    static final Network NETWORK = Network.newNetwork();
    static final KafkaContainer KAFKA = Stack.kafka(NETWORK);
    static final GenericContainer<?> CONNECT = Stack.connect(NETWORK);
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    static {
        KAFKA.start();
        CONNECT.start();
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("tmf688.connect.url", () -> "http://" + CONNECT.getHost() + ":" + CONNECT.getMappedPort(8083));
        registry.add("tmf688.storage.type", () -> "postgres");
        registry.add("tmf688.storage.postgres.url", POSTGRES::getJdbcUrl);
        registry.add("tmf688.storage.postgres.username", POSTGRES::getUsername);
        registry.add("tmf688.storage.postgres.password", POSTGRES::getPassword);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
        CONNECT.stop();
        KAFKA.stop();
        NETWORK.close();
    }

    @Override
    String connectUrl() {
        return "http://" + CONNECT.getHost() + ":" + CONNECT.getMappedPort(8083);
    }
}
