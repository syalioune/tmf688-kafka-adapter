package com.syalioune.tmf688.adapter.connect;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.config.Tmf688Properties.HttpSinkFlavour;
import com.syalioune.tmf688.adapter.domain.EventQueryParser;
import com.syalioune.tmf688.adapter.domain.TmfHeaders;
import com.syalioune.tmf688.adapter.registry.TopicEntry;

class AivenHttpSinkConfigFactoryTest {

    static Tmf688Properties.Connect connect(Map<String, String> extra) {
        return new Tmf688Properties.Connect(URI.create("http://connect:8083"), HttpSinkFlavour.AIVEN, "tmf688-hub-",
                1, 5, 1000L, "tmf688.dlq.", (short) 1, Duration.ofSeconds(5), Duration.ofSeconds(30), null, extra,
                null, null);
    }

    static HubSpec spec(String query) {
        TopicEntry topic = new TopicEntry("t-1", "ProductInventory", null, null, "tmf688.productinventory", Instant.now());
        return new HubSpec("h-1", "tmf688-hub-h-1", topic, "https://listener.example.com/events", query,
                EventQueryParser.parseHubQuery(query));
    }

    @Test
    void rendersSinkSettingsAndHubMetadata() {
        Map<String, String> c = new AivenHttpSinkConfigFactory(connect(Map.of())).build(spec(null));

        assertThat(c)
                .containsEntry("connector.class", AivenHttpSinkConfigFactory.CONNECTOR_CLASS)
                .containsEntry("name", "tmf688-hub-h-1")
                .containsEntry("topics", "tmf688.productinventory")
                .containsEntry("http.url", "https://listener.example.com/events")
                .containsEntry("batching.enabled", "false")
                .containsEntry("consumer.override.auto.offset.reset", "latest")
                .containsEntry("errors.deadletterqueue.topic.name", "tmf688.dlq.h-1")
                .containsEntry(HubConnectorKeys.TOPIC_ID, "t-1")
                .containsEntry(HubConnectorKeys.HUB_ID, "h-1")
                .containsEntry(HubConnectorKeys.QUERY, "")
                .doesNotContainKeys("transforms", "predicates");
    }

    @Test
    void translatesEachCriterionIntoAFilterTransform() {
        Map<String, String> c = new AivenHttpSinkConfigFactory(connect(Map.of()))
                .build(spec("eventType=ProductDeleteEvent,ProductCreateEvent&domain!=Internal"));

        assertThat(c)
                .containsEntry("transforms", "tmf688f0,tmf688f1")
                .containsEntry("predicates", "tmf688p0,tmf688p1")
                .containsEntry("transforms.tmf688f0.type", HubConnectorKeys.FILTER_SMT_CLASS)
                .containsEntry("transforms.tmf688f0.predicate", "tmf688p0")
                .containsEntry("transforms.tmf688f0.negate", "true")
                .containsEntry("predicates.tmf688p0.type", HubConnectorKeys.HEADER_PREDICATE_CLASS)
                .containsEntry("predicates.tmf688p0.header.name", TmfHeaders.EVENT_TYPE)
                .containsEntry("predicates.tmf688p0.values", "ProductCreateEvent,ProductDeleteEvent")
                .containsEntry("transforms.tmf688f1.negate", "false")
                .containsEntry("predicates.tmf688p1.header.name", TmfHeaders.DOMAIN)
                .containsEntry("predicates.tmf688p1.values", "Internal");
    }

    @Test
    void extraConfigCannotOverrideHubMetadata() {
        Map<String, String> c = new AivenHttpSinkConfigFactory(connect(Map.of(
                "http.authorization.type", "static",
                HubConnectorKeys.TOPIC_ID, "hijacked"))).build(spec(null));

        assertThat(c).containsEntry("http.authorization.type", "static")
                .containsEntry(HubConnectorKeys.TOPIC_ID, "t-1");
    }

    @Test
    void apiLevelHubsOfATenantOnlyReceiveTheirOwnNotifications() {
        var factory = new AivenHttpSinkConfigFactory(connect(Map.of()));
        TopicEntry source = TopicEntry.notifications("tmf688.registry.notifications");
        var filter = EventQueryParser.parseHubQuery("eventType=TopicDeleteEvent");

        Map<String, String> c = factory.build(new HubSpec("h-1", "n", source, "https://l.example.com", null, filter,
                "acme", Map.of()));
        assertThat(c)
                .containsEntry("topics", "tmf688.registry.notifications")
                .containsEntry(HubConnectorKeys.TOPIC_ID, "")
                .containsEntry("transforms", "tmf688f0,tmf688f1")
                .containsEntry("predicates.tmf688p1.header.name", TmfHeaders.TENANT)
                .containsEntry("predicates.tmf688p1.values", "acme")
                .containsEntry("transforms.tmf688f1.negate", "true");

        assertThat(factory.build(new HubSpec("h-1", "n", source, "https://l.example.com", null, filter)))
                .containsEntry("transforms", "tmf688f0");
    }
}
