package com.syalioune.tmf688.adapter.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.net.URI;
import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.config.Tmf688Properties.HttpSinkFlavour;
import com.syalioune.tmf688.adapter.domain.TmfHeaders;

/** Generated configuration only: no test delivers events through the licensed Confluent connector. */
class ConfluentHttpSinkConfigFactoryTest {

    private static Tmf688Properties.Connect connect(String workerBootstrapServers) {
        return new Tmf688Properties.Connect(URI.create("http://connect:8083"), HttpSinkFlavour.CONFLUENT,
                "tmf688-hub-", 1, 5, 1000L, "tmf688.dlq.", (short) 3, Duration.ofSeconds(5), Duration.ofSeconds(30),
                workerBootstrapServers, Map.of(), null, null);
    }

    @Test
    void rendersSinkReporterAndHubMetadata() {
        Map<String, String> c = new ConfluentHttpSinkConfigFactory(connect("kafka:9092"))
                .build(AivenHttpSinkConfigFactoryTest.spec(null));

        assertThat(c)
                .containsEntry("connector.class", "io.confluent.connect.http.HttpSinkConnector")
                .containsEntry("http.api.url", "https://listener.example.com/events")
                .containsEntry("request.method", "POST")
                .containsEntry("headers", "Content-Type:application/json")
                .containsEntry("request.body.format", "string")
                .containsEntry("batch.max.size", "1")
                .containsEntry("max.retries", "5")
                .containsEntry("retry.backoff.ms", "1000")
                .containsEntry("behavior.on.error", "log")
                .containsEntry("confluent.topic.bootstrap.servers", "kafka:9092")
                .containsEntry("confluent.topic.replication.factor", "3")
                .containsEntry("reporter.bootstrap.servers", "kafka:9092")
                .containsEntry("reporter.error.topic.name", "tmf688.dlq.h-1.http-errors")
                .containsEntry("reporter.error.topic.replication.factor", "3")
                .containsEntry("reporter.result.topic.name", "tmf688.dlq.h-1.http-results")
                .containsEntry("reporter.result.topic.replication.factor", "3")
                .containsEntry("errors.deadletterqueue.topic.name", "tmf688.dlq.h-1")
                .containsEntry(HubConnectorKeys.HUB_ID, "h-1")
                .doesNotContainKeys("http.url", "batching.enabled");
    }

    @Test
    void filtersOnHeadersLikeTheAivenFlavour() {
        Map<String, String> c = new ConfluentHttpSinkConfigFactory(connect("kafka:9092"))
                .build(AivenHttpSinkConfigFactoryTest.spec("domain!=Internal"));

        assertThat(c)
                .containsEntry("transforms", "tmf688f0")
                .containsEntry("transforms.tmf688f0.negate", "false")
                .containsEntry("predicates.tmf688p0.type", HubConnectorKeys.HEADER_PREDICATE_CLASS)
                .containsEntry("predicates.tmf688p0.header.name", TmfHeaders.DOMAIN)
                .containsEntry("predicates.tmf688p0.values", "Internal");
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = " ")
    void requiresWorkerBootstrapServers(String missing) {
        assertThatIllegalStateException().isThrownBy(() -> new ConfluentHttpSinkConfigFactory(connect(missing)))
                .withMessageContaining("worker-bootstrap-servers");
    }
}
