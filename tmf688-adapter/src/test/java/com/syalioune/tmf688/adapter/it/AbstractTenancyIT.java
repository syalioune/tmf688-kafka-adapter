package com.syalioune.tmf688.adapter.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.syalioune.tmf688.adapter.api.ApiPaths;

import tools.jackson.databind.json.JsonMapper;

/**
 * Two tenants on one real Kafka and Connect cluster, identified by header. Subclasses choose the storage type; the
 * isolation must be the same with each.
 */
abstract class AbstractTenancyIT {

    static final JsonMapper JSON = JsonMapper.builder().build();

    @DynamicPropertySource
    static void tenancy(DynamicPropertyRegistry registry) {
        registry.add("tmf688.callback.block-private-networks", () -> "false");
        registry.add("tmf688.tenancy.enabled", () -> "true");
        registry.add("tmf688.tenancy.strategy", () -> "header");
        registry.add("tmf688.tenancy.tenants.acme.max-hubs", () -> "1");
    }

    @LocalServerPort
    int port;

    abstract String connectUrl();

    @Test
    void isolatesTenantsOnASharedCluster() throws Exception {
        String topics = "http://localhost:" + port + ApiPaths.BASE + "/topic";
        String body = "{\"name\":\"orders\"}";
        assertThat(send("GET", topics, null, null).statusCode()).isEqualTo(403);

        var created = send("POST", topics, "acme", body);
        assertThat(created.statusCode()).isEqualTo(201);
        String topic = topics + "/" + JSON.readTree(created.body()).get("id").asString();

        assertThat(send("GET", topics, "globex", null).body()).isEqualTo("[]");
        assertThat(send("GET", topic, "globex", null).statusCode()).isEqualTo(404);
        assertThat(send("GET", topic + "/event", "globex", null).statusCode()).isEqualTo(404);
        assertThat(send("POST", topics, "globex", body).statusCode()).isEqualTo(409);

        String hubBody = "{\"callback\":\"https://listener.example.com/cb\"}";
        var hub = send("POST", topic + "/hub", "acme", hubBody);
        assertThat(hub.statusCode()).isEqualTo(201);
        String hubId = JSON.readTree(hub.body()).get("id").asString();
        assertThat(send("GET", connectUrl() + "/connectors", null, null).body())
                .contains("tmf688-hub-acme-" + hubId);
        assertThat(send("POST", topic + "/hub", "acme", hubBody).statusCode()).isEqualTo(403);
        assertThat(send("GET", topic + "/hub/" + hubId, "globex", null).statusCode()).isEqualTo(404);
        assertThat(send("DELETE", topic + "/hub/" + hubId, "acme", null).statusCode()).isEqualTo(204);

        // The Kafka topic and its events are kept, so only acme may take the name again.
        assertThat(send("DELETE", topic, "acme", null).statusCode()).isEqualTo(204);
        assertThat(send("POST", topics, "globex", body).statusCode()).isEqualTo(409);
        assertThat(send("POST", topics, "acme", body).statusCode()).isEqualTo(201);

        String metrics = send("GET", "http://localhost:" + port + "/actuator/prometheus", null, null).body();
        assertThat(metrics).contains("tenant=\"acme\"").contains("tenant=\"other\"")
                .doesNotContain("tenant=\"globex\"")
                .contains("tmf688_tenant_topics");

        assertThat(send("GET", "http://localhost:" + port + "/v3/api-docs", null, null).body())
                .doesNotContain("\"name\":\"tenant\"");
    }

    private static HttpResponse<String> send(String method, String url, String tenant, String json)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(url)).method(method, json == null
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(json));
        if (json != null) {
            request.header("Content-Type", "application/json");
        }
        if (tenant != null) {
            request.header("X-Tenant-Id", tenant);
        }
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }
}
