package com.syalioune.tmf688.adapter.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.web.server.LocalServerPort;

import com.syalioune.tmf688.adapter.api.ApiPaths;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Behaviour of the API that every storage type must give, on a real Kafka and Connect cluster. */
abstract class AbstractIdempotencyIT {

    static final JsonMapper JSON = JsonMapper.builder().build();

    @LocalServerPort
    int port;

    abstract String connectUrl();

    String topics() {
        return "http://localhost:" + port + ApiPaths.BASE + "/topic";
    }

    @Test
    void repeatedWritesCreateOneResourceEach() {
        String name = "idem-" + UUID.randomUUID();
        String topicBody = "{\"name\":\"" + name + "\"}";

        var first = post(topics(), "topic-" + name, topicBody);
        var second = post(topics(), "topic-" + name, topicBody);
        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(second.statusCode()).isEqualTo(201);
        assertThat(second.body()).isEqualTo(first.body());
        assertThat(first.headers().firstValue("Idempotency-Replayed")).isEmpty();
        assertThat(second.headers().firstValue("Idempotency-Replayed")).contains("true");
        assertThat(json(get(topics() + "?name=" + name)).size()).isEqualTo(1);
        assertThat(post(topics(), "topic-" + name, "{\"name\":\"other\"}").statusCode()).isEqualTo(422);
        assertThat(post(topics(), null, topicBody).statusCode()).isEqualTo(409);

        String topic = topics() + "/" + json(first).get("id").asString();
        String event = "{\"eventType\":\"A\",\"event\":{}}";
        var published = post(topic + "/event", "event-" + name, event);
        var replayed = post(topic + "/event", "event-" + name, event);
        assertThat(published.statusCode()).isEqualTo(201);
        assertThat(replayed.body()).isEqualTo(published.body());
        assertThat(json(get(topic + "/event")).size()).isEqualTo(1);

        String hubBody = "{\"callback\":\"https://listener.example.com/cb\"}";
        var hub = post(topic + "/hub", "hub-" + name, hubBody);
        var hubAgain = post(topic + "/hub", "hub-" + name, hubBody);
        assertThat(hub.statusCode()).isEqualTo(201);
        assertThat(hubAgain.body()).isEqualTo(hub.body());
        assertThat(json(get(topic + "/hub")).size()).isEqualTo(1);

        String hubId = json(hub).get("id").asString();
        assertThat(Stack.send("DELETE", topic, null, null).statusCode()).isEqualTo(409);
        assertThat(Stack.send("DELETE", topic + "/hub/" + hubId, null, null).statusCode()).isEqualTo(204);
        assertThat(get(topic + "/hub/" + hubId).statusCode()).isEqualTo(404);
        assertThat(get(connectUrl() + "/connectors").body()).doesNotContain(hubId);
        assertThat(Stack.send("DELETE", topic, null, null).statusCode()).isEqualTo(204);
    }

    static HttpResponse<String> get(String url) {
        return Stack.send("GET", url, null, null);
    }

    static JsonNode json(HttpResponse<String> response) {
        return JSON.readTree(response.body());
    }

    static HttpResponse<String> post(String url, String key, String body) {
        var request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (key != null) {
            request.header("Idempotency-Key", key);
        }
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
