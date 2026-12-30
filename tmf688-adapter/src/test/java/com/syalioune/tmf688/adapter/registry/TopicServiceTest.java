package com.syalioune.tmf688.adapter.registry;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.kafka.core.KafkaAdmin;

import com.syalioune.tmf688.adapter.event.NotificationPublisher;
import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.api.model.TopicCreate;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.hub.HubService;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

class TopicServiceTest {

    private final Tmf688Properties props = new Binder(new MapConfigurationPropertySource(Map.of()))
            .bindOrCreate("tmf688", Tmf688Properties.class);

    @Test
    void namesMappingToInternalKafkaTopicsAreReserved() {
        KafkaAdmin admin = mock(KafkaAdmin.class);
        TopicService service = new TopicService(mock(TopicRegistry.class), mock(HubService.class), admin,
                mock(KafkaTopics.class), new ApiPaths(props), mock(NotificationPublisher.class), props);

        for (String name : new String[] {"registry.topic", "Registry.Topic", "dlq.anything"}) {
            assertThatThrownBy(() -> service.create(Tenant.NONE, new TopicCreate(name, null, null)))
                    .as(name).isInstanceOf(ApiException.class).hasMessageContaining("reserved");
        }
        verifyNoInteractions(admin);
    }
}
