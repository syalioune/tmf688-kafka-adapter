package com.syalioune.tmf688.adapter.tenancy;

import io.micrometer.common.KeyValue;
import io.micrometer.common.KeyValues;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.server.observation.DefaultServerRequestObservationConvention;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

/**
 * Adds a {@code tenant} tag to {@code http.server.requests}. Only configured tenants get their own value, so that
 * callers cannot create an unbounded number of time series.
 */
@Component
@ConditionalOnProperty(name = "tmf688.tenancy.enabled", havingValue = "true")
class TenantObservationConvention extends DefaultServerRequestObservationConvention {

    private final Tmf688Properties.Tenancy tenancy;

    TenantObservationConvention(Tmf688Properties props) {
        this.tenancy = props.tenancy();
    }

    @Override
    public KeyValues getLowCardinalityKeyValues(ServerRequestObservationContext context) {
        Object attribute = context.getCarrier().getAttribute(TenancyWebConfiguration.ATTRIBUTE);
        String value = "none";
        if (attribute instanceof Tenant tenant) {
            value = tenancy.isKnown(tenant.id()) ? tenant.id() : "other";
        }
        return super.getLowCardinalityKeyValues(context).and(KeyValue.of("tenant", value));
    }
}
