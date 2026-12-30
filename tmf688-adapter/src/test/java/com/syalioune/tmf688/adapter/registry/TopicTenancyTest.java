package com.syalioune.tmf688.adapter.registry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaAdmin;

import com.syalioune.tmf688.adapter.event.NotificationPublisher;
import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.api.model.Topic;
import com.syalioune.tmf688.adapter.api.model.TopicCreate;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.hub.HubService;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

class TopicTenancyTest {

    private static final Tenant ACME = new Tenant("acme", false);
    private static final Tenant GLOBEX = new Tenant("globex", false);
    private static final Tenant DEFAULT = new Tenant("default", true);

    private final Tmf688Properties props = new Binder(new MapConfigurationPropertySource(Map.of(
            "tmf688.tenancy.enabled", "true",
            "tmf688.tenancy.tenants.acme.max-topics", "2")))
            .bindOrCreate("tmf688", Tmf688Properties.class);
    private final TopicRegistry registry = mock(TopicRegistry.class);
    private final KafkaTopics kafkaTopics = mock(KafkaTopics.class);
    private final NotificationPublisher notifications = mock(NotificationPublisher.class);
    private final TopicService service = new TopicService(registry, mock(HubService.class), mock(KafkaAdmin.class),
            kafkaTopics, new ApiPaths(props), notifications, props);

    private static TopicEntry entry(String id, String name, String tenant) {
        return new TopicEntry(id, name, null, null, "tmf688." + name, Instant.now(), tenant, null);
    }

    private static TopicCreate named(String name) {
        return new TopicCreate(name, null, null);
    }

    @Test
    void tenantsSeeOnlyTheirTopicsAndOldOnesBelongToTheDefaultTenant() {
        TopicEntry old = entry("1", "old", null);
        TopicEntry acme = entry("2", "orders", "acme");
        when(registry.findAll()).thenReturn(List.of(old, acme));
        when(registry.findById("2")).thenReturn(Optional.of(acme));

        assertThat(service.list(ACME)).extracting(Topic::name).containsExactly("orders");
        assertThat(service.list(DEFAULT)).extracting(Topic::name).containsExactly("old");
        assertThat(service.list(GLOBEX)).isEmpty();
        assertThat(service.list(Tenant.NONE)).hasSize(2);
        assertThatThrownBy(() -> service.get(GLOBEX, "2")).hasMessageContaining("does not exist");
        assertThatThrownBy(() -> service.delete(GLOBEX, "2")).hasMessageContaining("does not exist");
        verify(registry, never()).delete(any());
    }

    @Test
    void keptDataCanOnlyBeReusedByItsOwner() {
        when(kafkaTopics.createIfAbsent(any())).thenReturn(false);
        when(registry.retiredOwners("tmf688.orders")).thenReturn(Set.of("acme"));

        assertThat(service.create(ACME, named("orders")).name()).isEqualTo("orders");
        for (Tenant other : List.of(GLOBEX, DEFAULT)) {
            assertThatThrownBy(() -> service.create(other, named("orders"))).hasMessageContaining("not available");
        }
    }

    @Test
    void dataWithoutARecordedOwnerBelongsToTheDefaultTenant() {
        when(kafkaTopics.createIfAbsent(any())).thenReturn(false);
        when(registry.retiredOwners(any())).thenReturn(Set.of());

        assertThatThrownBy(() -> service.create(ACME, named("legacy"))).hasMessageContaining("not available");
        assertThat(service.create(DEFAULT, named("legacy")).name()).isEqualTo("legacy");
    }

    @Test
    void deletingKeepsTheOwnerOfTheData() {
        TopicEntry acme = entry("2", "orders", "acme");
        when(registry.findById("2")).thenReturn(Optional.of(acme));

        service.delete(ACME, "2");

        verify(registry).retire(acme, "acme");
        verify(registry, never()).delete(any());
    }

    @Test
    void kafkaTopicIsDeletedBeforeItsMetadata() {
        TopicEntry acme = entry("2", "orders", "acme");
        when(registry.findById("2")).thenReturn(Optional.of(acme));

        deletingKafkaTopics().delete(ACME, "2");

        var order = inOrder(kafkaTopics, registry, notifications);
        order.verify(kafkaTopics).delete("tmf688.orders");
        order.verify(registry).delete("2");
        order.verify(notifications).topicDeleted(any(), eq("acme"));
        verify(registry, never()).retire(any(), any());
    }

    @Test
    void failedKafkaDeletionIsReportedAndLeavesTheTopicInPlace() {
        TopicEntry acme = entry("2", "orders", "acme");
        when(registry.findById("2")).thenReturn(Optional.of(acme));
        doThrow(ApiException.unavailable("Kafka", null)).when(kafkaTopics).delete("tmf688.orders");

        for (Tenant tenant : List.of(ACME, Tenant.NONE)) {
            assertThatThrownBy(() -> deletingKafkaTopics().delete(tenant, "2"))
                    .isInstanceOfSatisfying(ApiException.class,
                            e -> assertThat(e.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
        }
        verify(registry, never()).delete(any());
        verify(registry, never()).retire(any(), any());
        verifyNoInteractions(notifications);
    }

    /** Same mocks, with {@code tmf688.topics.delete-kafka-topic=true}. */
    private TopicService deletingKafkaTopics() {
        Tmf688Properties deleting = new Binder(new MapConfigurationPropertySource(Map.of(
                "tmf688.tenancy.enabled", "true",
                "tmf688.topics.delete-kafka-topic", "true")))
                .bindOrCreate("tmf688", Tmf688Properties.class);
        return new TopicService(registry, mock(HubService.class), mock(KafkaAdmin.class), kafkaTopics,
                new ApiPaths(deleting), notifications, deleting);
    }

    @Test
    void enforcesTheTopicQuota() {
        when(registry.findAll()).thenReturn(List.of(entry("1", "a", "acme"), entry("2", "b", "acme")));

        assertThatThrownBy(() -> service.create(ACME, named("c")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.code()).isEqualTo("QUOTA_EXCEEDED"));
        verify(kafkaTopics, never()).createIfAbsent(any());
    }
}
