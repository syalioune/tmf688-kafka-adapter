package com.syalioune.tmf688.adapter.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import com.syalioune.tmf688.adapter.hub.PostgresMaintenance;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PostgresStorageIT extends AbstractIdempotencyIT {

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
        registry.add("tmf688.callback.block-private-networks", () -> "false");
        registry.add("tmf688.storage.type", () -> "postgres");
        registry.add("tmf688.storage.postgres.url", POSTGRES::getJdbcUrl);
        registry.add("tmf688.storage.postgres.username", POSTGRES::getUsername);
        registry.add("tmf688.storage.postgres.password", POSTGRES::getPassword);
    }

    @Autowired
    PostgresMaintenance maintenance;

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

    @Test
    void recreatesAMissingConnector() {
        var topicResponse = post(topics(), null, "{\"name\":\"restore-" + UUID.randomUUID() + "\"}");
        String topic = topics() + "/" + json(topicResponse).get("id").asString();
        String hubId = json(post(topic + "/hub", null,
                "{\"callback\":\"https://listener.example.com/cb\",\"query\":\"eventType=A\"}")).get("id").asString();
        String connector = connectUrl() + "/connectors/tmf688-hub-" + hubId;
        String before = get(connector + "/config").body();

        assertThat(Stack.send("DELETE", connector, null, null).statusCode()).isEqualTo(204);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            maintenance.run();
            assertThat(json(get(connector + "/config"))).isEqualTo(JSON.readTree(before));
        });

        assertThat(Stack.send("DELETE", topic + "/hub/" + hubId, null, null).statusCode()).isEqualTo(204);
        maintenance.run();
        assertThat(get(connector + "/config").statusCode()).isEqualTo(404);
    }
}
