package com.syalioune.tmf688.adapter.registry;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

/** Takes the instance out of readiness while its view of the topic registry can be stale. */
@Component
class TopicRegistryHealthIndicator implements HealthIndicator {

    private final TopicStore registry;

    TopicRegistryHealthIndicator(TopicStore registry) {
        this.registry = registry;
    }

    @Override
    public Health health() {
        return (registry.isHealthy() ? Health.up() : Health.down()).build();
    }
}
