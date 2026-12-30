package com.syalioune.tmf688.adapter.registry;

import java.util.stream.Stream;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

/** Registry state as metrics. Dashboards and alerts in deploy/monitoring use these names. */
@Component
class TopicRegistryMetrics implements MeterBinder {

    private final TopicStore registry;

    private final Tmf688Properties.Tenancy tenancy;

    TopicRegistryMetrics(TopicStore registry, Tmf688Properties props) {
        this.registry = registry;
        this.tenancy = props.tenancy();
    }

    @Override
    public void bindTo(MeterRegistry meters) {
        Gauge.builder("tmf688.topic.registry.healthy", registry, r -> r.isHealthy() ? 1 : 0)
                .description("1 while the topic metadata store is usable")
                .register(meters);
        Gauge.builder("tmf688.topics", registry, r -> r.findAll().size())
                .description("TMF topics known to this instance")
                .register(meters);
        if (tenancy.enabled()) {
            // Configured tenants only: the set of time series stays bounded.
            Stream.concat(Stream.of(tenancy.defaultTenant()), tenancy.tenants().keySet().stream())
                    .distinct()
                    .forEach(id -> bindTenant(meters, new Tenant(id, id.equals(tenancy.defaultTenant()))));
        }
    }

    private void bindTenant(MeterRegistry meters, Tenant tenant) {
        Gauge.builder("tmf688.tenant.topics", registry,
                        r -> r.findAll().stream().filter(t -> tenant.owns(t.tenant())).count())
                .description("TMF topics of a configured tenant")
                .tag("tenant", tenant.id())
                .register(meters);
    }
}
