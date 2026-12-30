package com.syalioune.tmf688.adapter.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.testcontainers.Testcontainers;

import com.syalioune.tmf688.adapter.api.ApiPaths;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Automated verification of the TMF688B conformance profile v4.0.0, of the TMF688 v4.0.0 Swagger contract and of the
 * user guide samples, against the full application. One subclass per storage type.
 * <p>
 * The expectations below are transcribed from those documents, not derived from the implementation. Where this project
 * deliberately differs, a test named {@code deviation...} pins the behaviour that docs/conformance.md describes.
 */
abstract class AbstractConformanceIT {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** Mandatory attributes of the profile, "Resource model conformance". */
    private static final List<String> HUB_MANDATORY = List.of("id", "callback");
    private static final List<String> EVENT_MANDATORY =
            List.of("id", "href", "@type", "event", "eventId", "eventTime", "eventType");
    private static final List<String> TOPIC_MANDATORY = List.of("id", "href", "name");

    /** Bodies received by the listener, per callback path. */
    private static final Map<String, List<JsonNode>> RECEIVED = new java.util.concurrent.ConcurrentHashMap<>();
    static final HttpServer LISTENER = listener();

    static {
        Testcontainers.exposeHostPorts(LISTENER.getAddress().getPort()); // before the containers start
    }

    @LocalServerPort
    int port;

    // ---------------------------------------------------------------- Swagger contract

    @Test
    void servesEveryOperationOfTheSwaggerDefinition() throws IOException {
        JsonNode official = swagger();
        JsonNode served = json(send("GET", root() + "/v3/api-docs", null));
        assertThat(official.get("basePath").asString()).isEqualTo(ApiPaths.BASE + "/");

        Map<String, JsonNode> operations = new LinkedHashMap<>();
        served.get("paths").properties().forEach(path -> path.getValue().properties().forEach(operation ->
                operations.put(operation.getKey() + " " + anonymise(path.getKey()), operation.getValue())));

        List<String> problems = new ArrayList<>();
        official.get("paths").properties().stream()
                // Implemented by listeners, not by the API provider.
                .filter(path -> !path.getKey().startsWith("/listener/"))
                .forEach(path -> path.getValue().properties().forEach(expected -> {
                    String name = expected.getKey() + " " + anonymise(ApiPaths.BASE + path.getKey());
                    JsonNode actual = operations.get(name);
                    if (actual == null) {
                        problems.add("missing operation " + name);
                        return;
                    }
                    expected.getValue().get("responses").propertyNames().stream()
                            .filter(code -> code.startsWith("2") && !actual.get("responses").has(code))
                            .forEach(code -> problems.add(name + " does not declare " + code));
                    for (JsonNode parameter : expected.getValue().path("parameters").values()) {
                        if (parameter.path("in").asString("").equals("query")
                                && actual.path("parameters").valueStream().noneMatch(
                                        p -> p.get("name").asString().equals(parameter.get("name").asString()))) {
                            problems.add(name + " lacks query parameter " + parameter.get("name").asString());
                        }
                    }
                }));
        assertThat(problems).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"Topic", "Topic_Create=TopicCreate", "Hub", "Hub_Create=HubCreate"})
    void resourcesDeclareEveryAttributeOfTheSwaggerDefinition(String names) throws IOException {
        String[] split = names.split("=");
        Set<String> expected = Set.copyOf(swagger().at("/definitions/" + split[0] + "/properties").propertyNames());
        JsonNode served = json(send("GET", root() + "/v3/api-docs", null));
        assertThat(served.at("/components/schemas/" + split[split.length - 1] + "/properties").propertyNames())
                .containsAll(expected);
    }

    // ---------------------------------------------------------------- profile: operations and mandatory attributes

    @Test
    void createsAndRetrievesEveryResourceWithItsMandatoryAttributes() {
        String name = unique("mandatory");
        JsonNode topic = created("/topic", "{\"name\":\"" + name + "\"}");
        assertHas(topic, TOPIC_MANDATORY);
        String base = "/topic/" + topic.get("id").asString();
        assertHas(ok(base), TOPIC_MANDATORY);
        ok("/topic").values().forEach(t -> assertHas(t, TOPIC_MANDATORY));

        for (String hubs : List.of(base + "/hub", "/hub")) {
            JsonNode hub = created(hubs, "{\"callback\":\"" + callback("/unused") + "\"}");
            assertHas(hub, HUB_MANDATORY);
            String one = hubs + "/" + hub.get("id").asString();
            assertThat(hub.get("href").asString()).endsWith(ApiPaths.BASE + one);
            assertHas(ok(one), HUB_MANDATORY);
            assertThat(ok(hubs).values()).isNotEmpty().allSatisfy(h -> assertHas(h, HUB_MANDATORY));
            delete(one);
            assertThat(get(one).statusCode()).isEqualTo(404);
        }

        // Only what the profile requires from the consumer: the server supplies the rest.
        JsonNode event = created(base + "/event", "{\"eventId\":\"m-1\",\"eventType\":\"A\",\"event\":{\"a\":1}}");
        assertHas(event, EVENT_MANDATORY);
        assertHas(ok(base + "/event/m-1"), EVENT_MANDATORY);
        ok(base + "/event").values().forEach(e -> assertHas(e, EVENT_MANDATORY));

        delete(base);
        assertThat(get(base).statusCode()).isEqualTo(404);
    }

    @Test
    void unknownResourcesAre404WithATmfError() {
        String base = "/topic/" + topic("not-found");
        String unknown = UUID.randomUUID().toString();
        for (String path : List.of("/topic/" + unknown, "/topic/" + unknown + "/event",
                "/topic/" + unknown + "/hub", base + "/event/" + unknown, base + "/hub/" + unknown, "/hub/" + unknown)) {
            HttpResponse<String> response = get(path);
            assertThat(response.statusCode()).as(path).isEqualTo(404);
            assertThat(json(response).get("@type").asString()).isEqualTo("Error");
        }
    }

    @Test
    void rejectsCreationWithoutTheMandatoryAttributes() {
        String base = "/topic/" + topic("mandatory-input");
        Map<String, List<String>> invalid = Map.of(
                "/topic", List.of("{}", "{\"name\":\"\"}"),
                "/hub", List.of("{}", "{\"callback\":\" \"}"),
                base + "/hub", List.of("{}"),
                base + "/event", List.of("{\"event\":{}}", "{\"eventType\":\"A\"}",
                        "{\"eventType\":\"A\",\"event\":null}",
                        "{\"eventType\":\"A\",\"event\":{},\"relatedParty\":[{\"id\":\"p\"}]}",
                        "{\"eventType\":\"A\",\"event\":{},\"source\":{}}"));
        invalid.forEach((path, bodies) -> bodies.forEach(body ->
                assertThat(post(path, body).statusCode()).as(path + " " + body).isEqualTo(400)));
    }

    // ---------------------------------------------------------------- profile: attribute selection and filtering

    @Test
    void everyGetSupportsAttributeSelectionOfEachFirstLevelAttribute() {
        JsonNode topic = created("/topic", "{\"name\":\"" + unique("fields") + "\",\"contentQuery\":\"c\","
                + "\"headerQuery\":\"domain=h\",\"@type\":\"T\",\"@baseType\":\"B\",\"@schemaLocation\":\"https://s/t\"}");
        String base = "/topic/" + topic.get("id").asString();
        String hub = "{\"callback\":\"" + callback("/unused") + "\",\"query\":\"eventType=A\",\"@type\":\"H\","
                + "\"@baseType\":\"B\",\"@schemaLocation\":\"https://s/h\"}";
        String topicHub = base + "/hub/" + created(base + "/hub", hub).get("id").asString();
        String apiHub = "/hub/" + created("/hub", hub).get("id").asString();
        created(base + "/event", "{\"id\":\"f-1\",\"eventType\":\"A\",\"event\":{},\"domain\":\"d\",\"priority\":\"1\","
                + "\"title\":\"t\",\"description\":\"x\",\"correlationId\":\"c\"}");

        // single resource path -> collection path
        Map<String, String> resources = Map.of(base, "/topic", topicHub, base + "/hub", apiHub, "/hub",
                base + "/event/f-1", base + "/event");
        resources.forEach((one, all) -> {
            JsonNode full = ok(one);
            for (String attribute : full.propertyNames()) {
                if (attribute.equals("href")) {
                    continue;
                }
                assertThat(ok(one + "?fields=" + attribute).propertyNames()).as(one + " " + attribute)
                        .containsExactlyInAnyOrderElementsOf(Set.copyOf(List.of("id", "href", attribute)));
                assertThat(ok(all + "?fields=" + attribute).values()).as(all + " " + attribute).isNotEmpty()
                        .allSatisfy(r -> assertThat(r.propertyNames()).isSubsetOf("id", "href", attribute));
            }
            assertThat(ok(one + "?fields=none").propertyNames()).containsExactlyInAnyOrder("id", "href");
        });

        // The optional attributes given at creation survive the storage round trip.
        assertThat(ok(base).get("@schemaLocation").asString()).isEqualTo("https://s/t");
        assertThat(ok(base).get("@type").asString()).isEqualTo("T");
        for (String one : List.of(topicHub, apiHub)) {
            assertThat(ok(one).get("@type").asString()).isEqualTo("H");
            assertThat(ok(one).get("@baseType").asString()).isEqualTo("B");
        }
        delete(topicHub);
        delete(apiHub);
    }

    @Test
    void collectionsFilterOnAttributesCombinedWithAnd() {
        String name = unique("filtered");
        JsonNode topic = created("/topic", "{\"name\":\"" + name + "\",\"headerQuery\":\"domain=h\"}");
        String id = topic.get("id").asString();
        assertThat(ids(ok("/topic?name=" + name))).containsExactly(id);
        assertThat(ids(ok("/topic?name=" + name + "&headerQuery=domain%3Dh"))).containsExactly(id);
        assertThat(ids(ok("/topic?id=" + id + "&headerQuery=other"))).isEmpty();

        String base = "/topic/" + id;
        String first = created(base + "/hub", "{\"callback\":\"" + callback("/one") + "\"}").get("id").asString();
        String second = created(base + "/hub", "{\"callback\":\"" + callback("/two") + "\"}").get("id").asString();
        assertThat(ids(ok(base + "/hub?callback=" + callback("/two")))).containsExactly(second);
        assertThat(ids(ok(base + "/hub?id!=" + second))).containsExactly(first);
        assertThat(get(base + "/hub?limit=1&offset=1").headers().firstValue("X-Total-Count")).contains("2");
        assertThat(ok(base + "/hub?limit=1&offset=1").size()).isEqualTo(1);

        created(base + "/event", "{\"id\":\"e-1\",\"eventType\":\"A\",\"domain\":\"x\",\"description\":\"one\",\"event\":{}}");
        created(base + "/event", "{\"id\":\"e-2\",\"eventType\":\"A\",\"domain\":\"y\",\"description\":\"two\",\"event\":{}}");
        assertThat(ids(ok(base + "/event?eventType=A&domain=y"))).containsExactly("e-2");
        assertThat(ids(ok(base + "/event?id=e-1"))).containsExactly("e-1");
        assertThat(ids(ok(base + "/event?eventType=A&description=one"))).containsExactly("e-1");
        assertThat(ids(ok(base + "/event?offset=1"))).hasSize(1);

        for (String path : List.of("/topic?nmae=x", base + "/hub?nmae=x", base + "/event?nmae=x")) {
            assertThat(get(path).statusCode()).as(path).isEqualTo(400);
        }
        delete(base + "/hub/" + first);
        delete(base + "/hub/" + second);
    }

    // ---------------------------------------------------------------- user guide: notifications and samples

    @Test
    void apiLevelHubsReceiveTopicNotifications() {
        String path = "/notifications-" + UUID.randomUUID();
        String hub = created("/hub", "{\"callback\":\"" + callback(path) + "\"}").get("id").asString();
        // A new hub starts at the latest offset, so create topics until its consumer has joined.
        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(2)).until(() -> {
            topic("probe");
            return RECEIVED.containsKey(path);
        });

        String id = topic("notified");
        delete("/topic/" + id);
        await().atMost(Duration.ofMinutes(1)).until(() -> notifications(path, id).size() == 2);

        List<JsonNode> notifications = notifications(path, id);
        assertThat(notifications).extracting(n -> n.get("eventType").asString())
                .containsExactly("TopicCreateEvent", "TopicDeleteEvent");
        notifications.forEach(n -> {
            assertHas(n, List.of("eventId", "eventTime", "eventType", "event"));
            assertHas(n.at("/event/topic"), TOPIC_MANDATORY);
        });
        delete("/hub/" + hub);
        assertThat(send("DELETE", api("/hub/" + hub), null).statusCode()).isEqualTo(404);
    }

    @Test
    void acceptsTheUserGuideSamples() {
        String topic = created("/topic", "{\"name\":\"" + unique("AlarmManagement-Paris") + "\","
                + "\"headerQuery\":\"eventType=AlarmCreateNotification&domain=Paris\","
                + "\"contentQuery\":\"event.alarm.perceivedSeverity=CRITICAL\"}").get("id").asString();
        String sample = """
                {"@type":"AlarmCreateEvent","@schemaLocation":"http://xx/Event.schema.json","@baseType":"event",
                 "eventId":"256c42f0-7cae-4cfe-8b96-f5773796f8ff","eventTime":"2019-05-15T00:00",
                 "eventType":"AlarmCreateNotification","correlationId":"238764827364827t367","domain":"domain-x",
                 "priority":"Normal","timeOcurred":"2019-05-15T00:00","title":"Mail service not responding",
                 "source":{"id":"12345"},"reportingSystem":{"id":"34534","name":"MailServer"},
                 "relatedParty":[{"id":"12312","role":"Owner","@referredType":"Individual"}],
                 "event":{"alarm":{"@type":"alarm","perceivedSeverity":"CRITICAL"}}}""";
        JsonNode event = created("/topic/" + topic + "/event", sample);
        JsonNode sent = JSON.readTree(sample);
        sent.properties().forEach(p -> assertThat(event.get(p.getKey())).as(p.getKey()).isEqualTo(p.getValue()));
        delete("/topic/" + topic);
    }

    @Test
    void aHubWithoutQueryTakesTheHeaderQueryOfItsTopic() {
        String base = "/topic/" + created("/topic", "{\"name\":\"" + unique("defaults") + "\","
                + "\"headerQuery\":\"eventType=Wanted\"}").get("id").asString();
        String path = "/defaults-" + UUID.randomUUID();
        JsonNode inherited = created(base + "/hub", "{\"callback\":\"" + callback(path) + "\"}");
        assertThat(inherited.get("query").asString()).isEqualTo("eventType=Wanted");
        String own = created(base + "/hub", "{\"callback\":\"" + callback("/unused")
                + "\",\"query\":\"eventType=Other\"}").get("query").asString();
        assertThat(own).isEqualTo("eventType=Other");

        // A new hub starts at the latest offset. Same correlationId, so order is kept: unwanted before wanted.
        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofSeconds(2)).until(() -> {
            for (String type : List.of("Unwanted", "Wanted")) {
                created(base + "/event", "{\"eventType\":\"" + type + "\",\"correlationId\":\"c\",\"event\":{}}");
            }
            return RECEIVED.containsKey(path);
        });
        assertThat(RECEIVED.get(path)).allSatisfy(e -> assertThat(e.get("eventType").asString()).isEqualTo("Wanted"));
        ok(base + "/hub").values().forEach(h -> delete(base + "/hub/" + h.get("id").asString()));
    }

    @Test
    void aHeaderQueryThatNoHubCouldUseIsRejected() {
        assertThat(post("/topic", "{\"name\":\"" + unique("bad") + "\",\"headerQuery\":\"colour=red\"}")
                .statusCode()).isEqualTo(400);
    }

    @Test
    void earlierBasePathRemainsAnAlias() {
        String id = topic("alias");
        assertThat(send("GET", root() + ApiPaths.LEGACY_BASE + "/topic/" + id, null).statusCode()).isEqualTo(200);
    }

    // ---------------------------------------------------------------- documented deviations

    /** The user guide sample omits {@code @referredType}, which the conformance profile makes mandatory. */
    @Test
    void deviationTheProfileOverrulesTheUserGuideSample() {
        String base = "/topic/" + topic("referred-type");
        assertThat(post(base + "/event",
                "{\"eventType\":\"A\",\"event\":{},\"relatedParty\":[{\"id\":\"12312\",\"role\":\"Owner\"}]}")
                .statusCode()).isEqualTo(400);
    }

    /** The default hub filter cannot include the payload filter of the topic. */
    @Test
    void deviationContentQueryIsNotApplied() {
        String base = "/topic/" + created("/topic", "{\"name\":\"" + unique("content") + "\","
                + "\"contentQuery\":\"event.alarm.perceivedSeverity=CRITICAL\"}").get("id").asString();
        JsonNode hub = created(base + "/hub", "{\"callback\":\"" + callback("/unused") + "\"}");
        assertThat(hub.has("query")).isFalse();
        delete(base + "/hub/" + hub.get("id").asString());
    }

    /** The profile lists eventId as mandatory input; the server generates it when absent. */
    @Test
    void deviationEventIdIsGeneratedWhenAbsent() {
        String base = "/topic/" + topic("event-id");
        assertThat(created(base + "/event", "{\"eventType\":\"A\",\"event\":{}}").get("eventId").asString())
                .isNotBlank();
    }

    /** The user guide filters hubs on the payload; filtering here is on header attributes only. */
    @Test
    void deviationHubQueriesCannotFilterOnThePayload() {
        String base = "/topic/" + topic("payload-query");
        assertThat(post(base + "/hub", "{\"callback\":\"" + callback("/unused")
                + "\",\"query\":\"event.alarm.alarmType=QualityOfServiceAlarm\"}").statusCode()).isEqualTo(400);
    }

    // ---------------------------------------------------------------- helpers

    private static JsonNode swagger() throws IOException {
        try (var in = AbstractConformanceIT.class.getResourceAsStream("/conformance/TMF688-Event-v4.0.0.swagger.json")) {
            return JSON.readTree(in.readAllBytes());
        }
    }

    /** Path parameter names are not part of the contract. */
    private static String anonymise(String path) {
        return path.replaceAll("\\{[^}]+}", "{}");
    }

    private static String unique(String name) {
        return name + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static String callback(String path) {
        return "http://host.testcontainers.internal:" + LISTENER.getAddress().getPort() + path;
    }

    private static List<JsonNode> notifications(String path, String topicId) {
        return RECEIVED.getOrDefault(path, List.of()).stream()
                .filter(n -> n.at("/event/topic/id").asString("").equals(topicId))
                .toList();
    }

    private static void assertHas(JsonNode resource, List<String> attributes) {
        attributes.forEach(name -> assertThat(resource.hasNonNull(name)
                && !(resource.get(name).isString() && resource.get(name).asString().isBlank()))
                .as(name + " in " + resource).isTrue());
    }

    private static List<String> ids(JsonNode resources) {
        return resources.valueStream().map(r -> r.get("id").asString()).toList();
    }

    private static HttpResponse<String> send(String method, String url, String body) {
        return Stack.send(method, url, body, null);
    }

    private static JsonNode json(HttpResponse<String> response) {
        return JSON.readTree(response.body());
    }

    private String root() {
        return "http://localhost:" + port;
    }

    private String api(String path) {
        return root() + ApiPaths.BASE + path;
    }

    private HttpResponse<String> get(String path) {
        return send("GET", api(path), null);
    }

    private HttpResponse<String> post(String path, String body) {
        return send("POST", api(path), body);
    }

    private JsonNode ok(String path) {
        HttpResponse<String> response = get(path);
        assertThat(response.statusCode()).as(path + " " + response.body()).isEqualTo(200);
        return json(response);
    }

    private JsonNode created(String path, String body) {
        HttpResponse<String> response = post(path, body);
        assertThat(response.statusCode()).as(path + " " + response.body()).isEqualTo(201);
        return json(response);
    }

    private String topic(String name) {
        return created("/topic", "{\"name\":\"" + unique(name) + "\"}").get("id").asString();
    }

    private void delete(String path) {
        // A topic cannot be deleted until Connect has forgotten its hubs.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(send("DELETE", api(path), null).statusCode()).as(path).isEqualTo(204));
    }

    private static HttpServer listener() {
        try {
            HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
            server.createContext("/", exchange -> {
                RECEIVED.computeIfAbsent(exchange.getRequestURI().getPath(), k -> new CopyOnWriteArrayList<>())
                        .add(JSON.readTree(exchange.getRequestBody().readAllBytes()));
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
