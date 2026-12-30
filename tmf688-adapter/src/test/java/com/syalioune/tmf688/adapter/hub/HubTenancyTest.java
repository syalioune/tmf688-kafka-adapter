package com.syalioune.tmf688.adapter.hub;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetAddress;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.api.model.Hub;
import com.syalioune.tmf688.adapter.api.model.HubCreate;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.connect.AivenHttpSinkConfigFactory;
import com.syalioune.tmf688.adapter.connect.ConnectClient;
import com.syalioune.tmf688.adapter.connect.HubConnectorKeys;
import com.syalioune.tmf688.adapter.registry.TopicEntry;
import com.syalioune.tmf688.adapter.registry.TopicRegistry;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

class HubTenancyTest {

    private static final Tenant ACME = new Tenant("acme", false);
    private static final Tenant GLOBEX = new Tenant("globex", false);
    private static final Tenant DEFAULT = new Tenant("default", true);

    private final Tmf688Properties props = new Binder(new MapConfigurationPropertySource(Map.of(
            "tmf688.tenancy.enabled", "true",
            "tmf688.connect.extra-config.http.headers.authorization", "shared",
            "tmf688.tenancy.tenants.acme.max-hubs", "1",
            "tmf688.tenancy.tenants.acme.allowed-hosts", "*.acme.example.com",
            "tmf688.tenancy.tenants.acme.extra-config.[http.headers.authorization]", "acme-secret")))
            .bindOrCreate("tmf688", Tmf688Properties.class);

    private final Map<String, Map<String, String>> connectors = new LinkedHashMap<>();
    private final ConnectClient connect = mock(ConnectClient.class);
    private final TopicRegistry topics = mock(TopicRegistry.class);
    private final HubService service = new HubService(topics, new ConnectHubStore(connect), connect,
            new AivenHttpSinkConfigFactory(props.connect()),
            new CallbackValidator(new Tmf688Properties.Callback(false, false, null),
                    host -> new InetAddress[0]),
            new ApiPaths(props), props);

    @BeforeEach
    void fakeConnect() {
        Mockito.doAnswer(i -> connectors.put(i.getArgument(0), i.getArgument(1)))
                .when(connect).putConnectorConfig(anyString(), any());
        when(connect.listConnectorConfigs()).thenReturn(connectors);
        when(connect.getConnectorConfig(anyString()))
                .thenAnswer(i -> Optional.ofNullable(connectors.get(i.<String>getArgument(0))));
        when(connect.getConnectorState(anyString())).thenReturn(Optional.of("RUNNING"));
        topic("t-acme", "acme");
        topic("t-globex", "globex");
        topic("t-old", null);
    }

    private void topic(String id, String tenant) {
        when(topics.findById(id)).thenReturn(Optional.of(
                new TopicEntry(id, id, null, null, "tmf688." + id, Instant.now(), tenant, null)));
    }

    private static HubCreate callback(String host) {
        return new HubCreate("https://" + host + "/events", null);
    }

    @Test
    void namesTheConnectorAndDeadLetterTopicAfterTheTenant() {
        Hub hub = service.create(ACME, "t-acme", callback("a.acme.example.com"));

        assertThat(connectors).containsOnlyKeys("tmf688-hub-acme-" + hub.id());
        assertThat(connectors.values().iterator().next())
                .containsEntry("errors.deadletterqueue.topic.name", "tmf688.dlq.acme." + hub.id())
                .containsEntry(HubConnectorKeys.TENANT, "acme")
                .containsEntry("http.headers.authorization", "acme-secret");
        assertThat(service.get(ACME, "t-acme", hub.id()).status()).isEqualTo("RUNNING");
    }

    @Test
    void otherTenantsKeepTheSharedSettings() {
        service.create(GLOBEX, "t-globex", callback("globex.example.net"));

        assertThat(connectors.values().iterator().next())
                .containsEntry("http.headers.authorization", "shared");
    }

    @Test
    void anotherTenantCannotReachTheHub() {
        String id = service.create(ACME, "t-acme", callback("a.acme.example.com")).id();

        assertThatThrownBy(() -> service.list(GLOBEX, "t-acme")).hasMessageContaining("does not exist");
        assertThatThrownBy(() -> service.get(GLOBEX, "t-acme", id)).hasMessageContaining("does not exist");
        assertThatThrownBy(() -> service.delete(GLOBEX, "t-acme", id)).hasMessageContaining("does not exist");
        assertThatThrownBy(() -> service.create(GLOBEX, "t-acme", callback("globex.example.net")))
                .hasMessageContaining("does not exist");
        verify(connect, never()).deleteConnector(anyString());
    }

    @Test
    void restrictsCallbackHostsAndCountsHubs() {
        assertThatThrownBy(() -> service.create(ACME, "t-acme", callback("globex.example.net")))
                .hasMessageContaining("not in the allowed list");

        service.create(ACME, "t-acme", callback("a.acme.example.com"));
        assertThatThrownBy(() -> service.create(ACME, "t-acme", callback("b.acme.example.com")))
                .hasMessageContaining("1 of 1 hubs");
    }

    @Test
    void hubsCreatedWithoutTenancyBelongToTheDefaultTenant() {
        String id = UUID.randomUUID().toString();
        connectors.put("tmf688-hub-" + id, Map.of(HubConnectorKeys.HUB_ID, id, HubConnectorKeys.TOPIC_ID, "t-old",
                HubConnectorKeys.CALLBACK, "https://a.example.com"));

        assertThat(service.list(DEFAULT, "t-old")).extracting(Hub::id).containsExactly(id);
        service.delete(DEFAULT, "t-old", id);
        verify(connect).deleteConnector("tmf688-hub-" + id);
    }
}
