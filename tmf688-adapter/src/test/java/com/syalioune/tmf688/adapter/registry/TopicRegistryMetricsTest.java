package com.syalioune.tmf688.adapter.registry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

class TopicRegistryMetricsTest {

    @Test
    void healthGaugeFollowsTheReader() {
        TopicRegistry registry = mock(TopicRegistry.class);
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        Tmf688Properties props = new Binder(new MapConfigurationPropertySource(Map.of()))
                .bindOrCreate("tmf688", Tmf688Properties.class);
        new TopicRegistryMetrics(registry, props).bindTo(meters);

        when(registry.isHealthy()).thenReturn(true, false);

        assertThat(meters.get("tmf688.topic.registry.healthy").gauge().value()).isEqualTo(1);
        assertThat(meters.get("tmf688.topic.registry.healthy").gauge().value()).isZero();
    }
}
