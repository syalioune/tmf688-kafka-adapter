package com.syalioune.tmf688.adapter.connect;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import org.springframework.core.ParameterizedTypeReference;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import com.syalioune.tmf688.adapter.api.ApiException;

import tools.jackson.databind.JsonNode;

/** Thin client for the Kafka Connect REST API. Translates transport failures into TMF API errors. */
@Component
public class ConnectClient {

    private static final ParameterizedTypeReference<Map<String, String>> STRING_MAP = new ParameterizedTypeReference<>() {
    };
    private static final String CONNECT = "Kafka Connect";

    private final RestClient rest;

    public ConnectClient(RestClient kafkaConnectRestClient) {
        this.rest = kafkaConnectRestClient;
    }

    /** Creates or replaces a connector. Idempotent, safe to retry. */
    public void putConnectorConfig(String name, Map<String, String> config) {
        call(() -> rest.put()
                .uri("/connectors/{name}/config", name)
                .body(config)
                .retrieve()
                .toBodilessEntity());
    }

    public Optional<Map<String, String>> getConnectorConfig(String name) {
        try {
            return Optional.ofNullable(call(() -> rest.get()
                    .uri("/connectors/{name}/config", name)
                    .retrieve()
                    .body(STRING_MAP)));
        } catch (NotFound e) {
            return Optional.empty();
        }
    }

    /** @return true if the connector existed and was deleted */
    public boolean deleteConnector(String name) {
        try {
            call(() -> rest.delete().uri("/connectors/{name}", name).retrieve().toBodilessEntity());
            return true;
        } catch (NotFound e) {
            return false;
        }
    }

    /** Overall state: FAILED if the connector or any task failed, otherwise the connector state. */
    public Optional<String> getConnectorState(String name) {
        try {
            JsonNode status = call(() -> rest.get()
                    .uri("/connectors/{name}/status", name)
                    .retrieve()
                    .body(JsonNode.class));
            if (status == null) {
                return Optional.empty();
            }
            String connectorState = status.path("connector").path("state").asString("UNKNOWN");
            for (JsonNode task : status.path("tasks")) {
                if ("FAILED".equals(task.path("state").asString(""))) {
                    return Optional.of("FAILED");
                }
            }
            return Optional.of(connectorState);
        } catch (NotFound e) {
            return Optional.empty();
        }
    }

    /** All connectors with their configs, in one call ({@code ?expand=info}). */
    public Map<String, Map<String, String>> listConnectorConfigs() {
        JsonNode body = call(() -> rest.get()
                .uri("/connectors?expand=info")
                .retrieve()
                .body(JsonNode.class));
        Map<String, Map<String, String>> result = new LinkedHashMap<>();
        if (body == null) {
            return result;
        }
        for (Map.Entry<String, JsonNode> connector : body.properties()) {
            Map<String, String> config = new LinkedHashMap<>();
            for (Map.Entry<String, JsonNode> entry : connector.getValue().path("info").path("config").properties()) {
                config.put(entry.getKey(), entry.getValue().asString(""));
            }
            result.put(connector.getKey(), config);
        }
        return result;
    }

    // ---------------------------------------------------------------- error mapping

    private <T> T call(java.util.function.Supplier<T> request) {
        try {
            return request.get();
        } catch (HttpClientErrorException.NotFound e) {
            throw new NotFound();
        } catch (HttpClientErrorException.Conflict e) {
            throw ApiException.unavailable(CONNECT, e); // rebalance in progress: retryable
        } catch (HttpClientErrorException e) {
            // 400 = invalid connector config (e.g. plugin missing on the workers). Connect echoes config values,
            // which can include credentials from extra-config, so the body is logged and never returned to clients.
            throw ApiException.badGateway(CONNECT,
                    "Kafka Connect answered " + e.getStatusCode().value() + ", see server logs", e);
        } catch (HttpServerErrorException | ResourceAccessException e) {
            throw ApiException.unavailable(CONNECT, e);
        }
    }

    /** Internal signal for 404, converted to Optional/boolean by the public methods. */
    private static final class NotFound extends RuntimeException {
        NotFound() {
            super(null, null, false, false);
        }
    }
}
