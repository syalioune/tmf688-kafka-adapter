package com.syalioune.tmf688.adapter.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;

import com.syalioune.tmf688.adapter.Tmf688AdapterApplication;
import com.syalioune.tmf688.adapter.api.ApiPaths;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Real Kafka, real Connect worker, real HTTP sink: publish, filter, deliver, read back. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DeliveryIT {

    static final JsonMapper JSON = JsonMapper.builder().build();
    /** Event ids received by the listener, per callback path. */
    static final Map<String, List<String>> RECEIVED = new ConcurrentHashMap<>();

    static final HttpServer LISTENER = listener();
    static final Network NETWORK = Network.newNetwork();
    static final KafkaContainer KAFKA = Stack.kafka(NETWORK);
    static final GenericContainer<?> CONNECT = Stack.connect(NETWORK);

    static {
        Testcontainers.exposeHostPorts(LISTENER.getAddress().getPort()); // before the containers start
        CONNECT.withAccessToHost(true);
        KAFKA.start();
        CONNECT.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("tmf688.connect.url", DeliveryIT::connectUrl);
        registry.add("tmf688.callback.allow-http", () -> "true");
        registry.add("tmf688.callback.block-private-networks", () -> "false");
    }

    @LocalServerPort
    int port;

    @AfterAll
    static void stop() {
        LISTENER.stop(0);
        CONNECT.stop();
        KAFKA.stop();
        NETWORK.close();
    }

    @Test
    void hubDeliveryAndEventRetrievalFilterIdentically() {
        String topic = createTopic("parity");
        List<String> queries = List.of(
                "",
                "eventType=A",
                "eventType=A,B&domain!=Internal",
                "domain!=Internal",
                "priority=1&title=hello world",
                "domain=Y&domain!=Internal");
        Map<String, String> hubs = new LinkedHashMap<>(); // query -> listener path
        for (String query : queries) {
            String path = "/" + UUID.randomUUID();
            createHub(topic, path, query);
            hubs.put(query, path);
        }

        // Matches every query. A new hub starts at the latest offset, so publish until all of them receive.
        String probe = "\"eventType\":\"A\",\"domain\":\"Y\",\"priority\":\"1\",\"title\":\"hello world\"";
        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(2)).until(() -> {
            publish(topic, "probe-" + UUID.randomUUID(), probe);
            return hubs.values().stream().allMatch(path -> RECEIVED.containsKey(path));
        });

        Map<String, String> matrix = new LinkedHashMap<>();
        matrix.put("type-a", "\"eventType\":\"A\"");
        matrix.put("type-b", "\"eventType\":\"B\",\"domain\":\"Y\"");
        matrix.put("type-c", "\"eventType\":\"C\",\"domain\":\"Y\"");
        matrix.put("internal", "\"eventType\":\"A\",\"domain\":\"Internal\"");
        matrix.put("padded", "\"eventType\":\"  A  \",\"domain\":\" Internal \"");
        matrix.put("numeric", "\"eventType\":\"C\",\"priority\":1,\"title\":\"hello world\"");
        matrix.put("blank-domain", "\"eventType\":\"A\",\"domain\":\"   \"");
        matrix.put("lower-case", "\"eventType\":\"a\"");
        matrix.forEach((id, attributes) -> publish(topic, id, attributes));
        // Same correlationId, so same partition: once this arrives, every event before it has been processed.
        publish(topic, "last", probe);
        await().atMost(Duration.ofMinutes(1))
                .until(() -> hubs.values().stream().allMatch(path -> RECEIVED.get(path).contains("last")));

        Map<String, Set<String>> delivered = new LinkedHashMap<>();
        Map<String, Set<String>> retrieved = new LinkedHashMap<>();
        hubs.forEach((query, path) -> {
            delivered.put(query, RECEIVED.get(path).stream().filter(matrix::containsKey).collect(Collectors.toSet()));
            retrieved.put(query, retrieve(topic, query).stream().filter(matrix::containsKey).collect(Collectors.toSet()));
        });

        assertThat(delivered).isEqualTo(retrieved);
        // Guards against both paths being wrong in the same way.
        assertThat(delivered.get("")).containsExactlyInAnyOrderElementsOf(matrix.keySet());
        assertThat(delivered.get("eventType=A,B&domain!=Internal"))
                .containsExactlyInAnyOrder("type-a", "type-b", "blank-domain");
        assertThat(delivered.get("priority=1&title=hello world")).containsExactly("numeric");
    }

    @Test
    void resourcesLifecycleAndRegistryReload() {
        String topic = createTopic("lifecycle");
        publish(topic, "e-1", "\"eventType\":\"A\"");
        assertThat(get("/topic/" + topic + "/event/e-1").get("id").asString()).isEqualTo("e-1");

        String hub = createHub(topic, "/lifecycle", "eventType=A");
        await().atMost(Duration.ofMinutes(1)).ignoreExceptions().untilAsserted(() -> assertThat(
                get("/topic/" + topic + "/hub/" + hub).get("status").asString()).isEqualTo("RUNNING"));
        assertThat(Stack.send("DELETE", api("/topic/" + topic), null, null).statusCode()).isEqualTo(409);

        // A second instance rebuilds its view of the topics from the compacted topic.
        try (var second = new SpringApplicationBuilder(Tmf688AdapterApplication.class).run(
                "--server.port=0", "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--tmf688.connect.url=" + connectUrl())) {
            String base = "http://localhost:" + second.getEnvironment().getProperty("local.server.port");
            assertThat(Stack.send("GET", base + ApiPaths.BASE + "/topic/" + topic, null, null).statusCode())
                    .isEqualTo(200);
        }

        assertThat(Stack.send("DELETE", api("/topic/" + topic + "/hub/" + hub), null, null).statusCode())
                .isEqualTo(204);
        await().atMost(Duration.ofSeconds(30)).ignoreExceptions().untilAsserted(() -> assertThat(
                Stack.send("DELETE", api("/topic/" + topic), null, null).statusCode()).isEqualTo(204));
    }

    @Test
    void servesTheOpenApiDocumentAndReadiness() {
        JsonNode spec = JSON.readTree(Stack.send("GET", root() + "/v3/api-docs", null, null).body());
        assertThat(spec.get("paths").propertyNames()).contains(
                ApiPaths.BASE + "/topic", ApiPaths.BASE + "/topic/{topicId}/event",
                ApiPaths.BASE + "/topic/{topicId}/event/{eventId}", ApiPaths.BASE + "/topic/{topicId}/hub/{hubId}");
        assertThat(spec.at("/components/schemas/TmfError").isObject()).isTrue();
        assertThat(spec.has("security")).isFalse();
        assertThat(Stack.send("GET", root() + "/actuator/health/readiness", null, null).body()).contains("UP");
    }

    // ---------------------------------------------------------------- helpers

    private static String connectUrl() {
        return "http://" + CONNECT.getHost() + ":" + CONNECT.getMappedPort(8083);
    }

    private String root() {
        return "http://localhost:" + port;
    }

    private String api(String path) {
        return root() + ApiPaths.BASE + path;
    }

    private JsonNode get(String path) {
        var response = Stack.send("GET", api(path), null, null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return JSON.readTree(response.body());
    }

    private JsonNode create(String path, String body) {
        var response = Stack.send("POST", api(path), body, null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
        return JSON.readTree(response.body());
    }

    private String createTopic(String name) {
        return create("/topic", "{\"name\":\"" + name + "\"}").get("id").asString();
    }

    private String createHub(String topic, String path, String query) {
        String callback = "http://host.testcontainers.internal:" + LISTENER.getAddress().getPort() + path;
        return create("/topic/" + topic + "/hub",
                "{\"callback\":\"" + callback + "\",\"query\":\"" + query + "\"}").get("id").asString();
    }

    private void publish(String topic, String id, String attributes) {
        create("/topic/" + topic + "/event",
                "{\"id\":\"" + id + "\",\"correlationId\":\"same\",\"event\":{}," + attributes + "}");
    }

    private List<String> retrieve(String topic, String query) {
        String encoded = Arrays.stream(query.split("&")).filter(c -> !c.isEmpty()).map(criterion -> {
            int split = criterion.indexOf('=') + 1;
            return criterion.substring(0, split)
                    + URLEncoder.encode(criterion.substring(split), StandardCharsets.UTF_8);
        }).collect(Collectors.joining("&"));
        List<String> ids = new ArrayList<>();
        get("/topic/" + topic + "/event?limit=500&" + encoded).forEach(e -> ids.add(e.get("id").asString()));
        return ids;
    }

    private static HttpServer listener() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
            server.createContext("/", exchange -> {
                JsonNode event = JSON.readTree(exchange.getRequestBody().readAllBytes());
                RECEIVED.computeIfAbsent(exchange.getRequestURI().getPath(), k -> new CopyOnWriteArrayList<>())
                        .add(event.get("id").asString());
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            });
            server.start();
            return server;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
