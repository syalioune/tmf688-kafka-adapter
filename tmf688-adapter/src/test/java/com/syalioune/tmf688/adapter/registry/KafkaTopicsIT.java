package com.syalioune.tmf688.adapter.registry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.testcontainers.kafka.KafkaContainer;

import com.syalioune.tmf688.adapter.api.ApiException;

class KafkaTopicsIT {

    private static KafkaTopics topics(String bootstrapServers) {
        return new KafkaTopics(new KafkaAdmin(Map.of("bootstrap.servers", bootstrapServers,
                "request.timeout.ms", "2000", "default.api.timeout.ms", "5000")));
    }

    @Test
    void deletionCanBeRepeated() {
        try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0")) {
            kafka.start();
            KafkaTopics topics = topics(kafka.getBootstrapServers());
            var orders = TopicBuilder.name("tmf688.orders").partitions(1).replicas(1).build();
            assertThat(topics.createIfAbsent(orders)).isTrue();
            assertThat(topics.createIfAbsent(orders)).isFalse();

            topics.delete("tmf688.orders");

            assertThatCode(() -> topics.delete("tmf688.orders")).doesNotThrowAnyException();
            assertThat(topics.createIfAbsent(orders)).isTrue();
        }
    }

    @Test
    void unreachableKafkaIsReported() {
        assertThatThrownBy(() -> topics("localhost:1").delete("tmf688.orders"))
                .isInstanceOfSatisfying(ApiException.class,
                        e -> assertThat(e.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
    }
}
