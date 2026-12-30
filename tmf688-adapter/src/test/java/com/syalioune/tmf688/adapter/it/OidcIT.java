package com.syalioune.tmf688.adapter.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.MountableFile;

import com.syalioune.tmf688.adapter.api.ApiPaths;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Real Keycloak tokens, using the realm shipped for the compose stack. Connect is not needed. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class OidcIT {

    /** Redirect URI registered in the demo realm; nothing has to listen there. */
    static final String CONSOLE = "http://localhost:8080/ui/index.html";

    static final Network NETWORK = Network.newNetwork();
    static final KafkaContainer KAFKA = Stack.kafka(NETWORK);
    static final GenericContainer<?> KEYCLOAK = new GenericContainer<>("quay.io/keycloak/keycloak:26.8.2")
            .withCommand("start-dev", "--import-realm")
            .withCopyFileToContainer(
                    MountableFile.forHostPath(Stack.ROOT.resolve("deploy/keycloak/tmf688-realm.json"), 0644),
                    "/opt/keycloak/data/import/tmf688-realm.json")
            .withExposedPorts(8080)
            .waitingFor(Wait.forHttp("/realms/tmf688").forPort(8080).withStartupTimeout(Duration.ofMinutes(3)));

    static {
        KAFKA.start();
        KEYCLOAK.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("tmf688.security.enabled", () -> "true");
        registry.add("tmf688.security.issuer-uri", OidcIT::issuer);
        registry.add("tmf688.security.audience", () -> "tmf688-adapter");
        registry.add("tmf688.security.authorities-claim", () -> "realm_access.roles");
        registry.add("tmf688.ui.enabled", () -> "true");
        registry.add("tmf688.ui.oidc.client-id", () -> "tmf688-console");
    }

    @LocalServerPort
    int port;

    @AfterAll
    static void stop() {
        KEYCLOAK.stop();
        KAFKA.stop();
        NETWORK.close();
    }

    @Test
    void enforcesKeycloakRoles() throws Exception {
        String admin = token("tmf688-admin");
        String reader = token("tmf688-reader");
        String topics = "http://localhost:" + port + ApiPaths.BASE + "/topic";
        String body = "{\"name\":\"secured\"}";

        assertThat(Stack.send("GET", topics, null, null).statusCode()).isEqualTo(401);
        assertThat(Stack.send("GET", topics, null, "not-a-token").statusCode()).isEqualTo(401);
        assertThat(Stack.send("GET", topics, null, admin.substring(0, admin.length() - 4)).statusCode())
                .isEqualTo(401);
        assertThat(Stack.send("GET", topics, null, reader).statusCode()).isEqualTo(200);
        assertThat(Stack.send("POST", topics, body, reader).statusCode()).isEqualTo(403);
        assertThat(Stack.send("POST", topics, body, admin).statusCode()).isEqualTo(201);
    }

    @Test
    void documentationAndProbesStayPublicAndTheSpecDeclaresBearerAuth() {
        String root = "http://localhost:" + port;
        assertThat(Stack.send("GET", root + "/actuator/health/readiness", null, null).statusCode()).isEqualTo(200);
        var spec = Stack.send("GET", root + "/v3/api-docs", null, null);
        assertThat(spec.statusCode()).isEqualTo(200);
        assertThat(JsonMapper.builder().build().readTree(spec.body()).at("/components/securitySchemes/bearer/scheme")
                .asString()).isEqualTo("bearer");
        assertThat(Stack.send("GET", root + "/actuator/prometheus", null, null).statusCode()).isEqualTo(401);
    }

    /** The requests that oidc.js makes, with the console client of the demo realm. */
    @Test
    void consoleUsersSignInWithACodeAndPkceAndRenewTheirToken() throws Exception {
        String root = "http://localhost:" + port;
        var json = JsonMapper.builder().build();
        var signIn = json.readTree(Stack.send("GET", root + "/ui/config.json", null, null).body()).get("signIn");
        assertThat(signIn.get("issuer").asString()).isEqualTo(issuer());
        String client = signIn.get("clientId").asString();

        String verifier = "a-verifier-of-at-least-forty-three-characters-long";
        String challenge = Base64.getUrlEncoder().withoutPadding().encodeToString(
                MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(StandardCharsets.US_ASCII)));
        String authorize = issuer() + "/protocol/openid-connect/auth?" + form(Map.of("response_type", "code",
                "client_id", client, "redirect_uri", CONSOLE, "scope", signIn.get("scope").asString(), "state", "s"));

        try (HttpClient http = HttpClient.newHttpClient()) {
            var withoutPkce = http.send(HttpRequest.newBuilder(URI.create(authorize)).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(withoutPkce.headers().firstValue("Location").orElse("")).contains("error=invalid_request");

            var login = http.send(HttpRequest.newBuilder(URI.create(authorize + "&code_challenge_method=S256"
                    + "&code_challenge=" + challenge)).build(), HttpResponse.BodyHandlers.ofString());
            var action = Pattern.compile("action=\"([^\"]+)\"").matcher(login.body());
            assertThat(action.find()).as("login form").isTrue();
            // Copied by hand: the cookies are "Secure", which Java's cookie manager does not send to http://localhost.
            String cookies = login.headers().allValues("Set-Cookie").stream()
                    .map(cookie -> cookie.substring(0, cookie.indexOf(';'))).collect(Collectors.joining("; "));
            var answer = http.send(HttpRequest.newBuilder(URI.create(action.group(1).replace("&amp;", "&")))
                    .header("Content-Type", "application/x-www-form-urlencoded").header("Cookie", cookies)
                    .POST(HttpRequest.BodyPublishers.ofString(form(
                            Map.of("username", "console-reader", "password", "console-reader"))))
                    .build(), HttpResponse.BodyHandlers.ofString());
            String location = answer.headers().firstValue("Location").orElse("");
            assertThat(location).startsWith(CONSOLE + "?").contains("state=s");
            String code = location.replaceFirst(".*[?&]code=([^&]+).*", "$1");

            var tokens = tokens(http, Map.of("grant_type", "authorization_code", "client_id", client,
                    "code", code, "redirect_uri", CONSOLE, "code_verifier", verifier));
            var renewed = tokens(http, Map.of("grant_type", "refresh_token", "client_id", client,
                    "refresh_token", tokens.get("refresh_token").asString()));

            String topics = root + ApiPaths.BASE + "/topic";
            for (var issued : List.of(tokens, renewed)) {
                String token = issued.get("access_token").asString();
                assertThat(Stack.send("GET", topics, null, token).statusCode()).isEqualTo(200);
                assertThat(Stack.send("POST", topics, "{\"name\":\"nope\"}", token).statusCode()).isEqualTo(403);
            }
        }
    }

    private static JsonNode tokens(HttpClient http, Map<String, String> parameters) throws Exception {
        var response = http.send(HttpRequest.newBuilder(URI.create(issuer() + "/protocol/openid-connect/token"))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .header("Origin", "http://localhost:8080")
                .POST(HttpRequest.BodyPublishers.ofString(form(parameters)))
                .build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        assertThat(response.headers().firstValue("Access-Control-Allow-Origin")).contains("http://localhost:8080");
        return JsonMapper.builder().build().readTree(response.body());
    }

    private static String form(Map<String, String> parameters) {
        return parameters.entrySet().stream()
                .map(p -> p.getKey() + "=" + URLEncoder.encode(p.getValue(), StandardCharsets.UTF_8))
                .collect(Collectors.joining("&"));
    }

    private static String issuer() {
        return "http://" + KEYCLOAK.getHost() + ":" + KEYCLOAK.getMappedPort(8080) + "/realms/tmf688";
    }

    private static String token(String client) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(issuer() + "/protocol/openid-connect/token"))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString("grant_type=client_credentials&client_id=" + client
                        + "&client_secret=" + client + "-secret"))
                .build();
        try (HttpClient http = HttpClient.newHttpClient()) {
            String response = http.send(request, HttpResponse.BodyHandlers.ofString()).body();
            return JsonMapper.builder().build().readTree(response).get("access_token").asString();
        }
    }
}
