package com.syalioune.tmf688.adapter.registry;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.api.ApiException;

/** Kafka topic operations that need to report their outcome. */
@Component
class KafkaTopics {

    private final KafkaAdmin kafkaAdmin;

    KafkaTopics(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    /**
     * Atomic on the broker, across adapter instances.
     *
     * @return false if the Kafka topic already existed
     */
    boolean createIfAbsent(NewTopic topic) {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            admin.createTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ApiException.unavailable("Kafka", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                return false;
            }
            throw ApiException.unavailable("Kafka", e);
        } catch (TimeoutException e) {
            throw ApiException.unavailable("Kafka", e);
        }
    }

    /**
     * Returns once Kafka confirmed the deletion. A topic that does not exist counts as deleted, so that a request
     * interrupted half way can be repeated.
     *
     * @throws ApiException 503 if the data may still be there
     */
    void delete(String kafkaTopic) {
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            admin.deleteTopics(List.of(kafkaTopic)).all().get(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ApiException.unavailable("Kafka", e);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
                throw ApiException.unavailable("Kafka", e);
            }
        } catch (TimeoutException | KafkaException e) {
            throw ApiException.unavailable("Kafka", e);
        }
    }
}
