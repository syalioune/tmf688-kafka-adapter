package com.syalioune.tmf688.adapter.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

class ApiPathsTest {

    @Test
    void clientSuppliedEventIdsStillProduceValidHrefs() {
        ApiPaths paths = new ApiPaths(new Binder(new MapConfigurationPropertySource(Map.of()))
                .bindOrCreate("tmf688", Tmf688Properties.class));

        String href = paths.event("t-1", "a b/c?d");

        assertThat(href).endsWith("/topic/t-1/event/a%20b%2Fc%3Fd");
        assertThat(URI.create(href).getPath()).endsWith("/event/a b/c?d");
    }
}
