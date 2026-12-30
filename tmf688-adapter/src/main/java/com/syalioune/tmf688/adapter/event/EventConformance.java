package com.syalioune.tmf688.adapter.event;

import com.syalioune.tmf688.adapter.api.ApiException;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Attributes that the TMF688B conformance profile makes mandatory when their parent is present. {@code eventType} and
 * {@code event} are checked by {@link EventPublisher}; the other mandatory attributes are filled by the server.
 */
final class EventConformance {

    private EventConformance() {
    }

    static void check(ObjectNode event) {
        reference(event, "source");
        reference(event, "reportingSystem");
        elements(event, "relatedParty", "id", "@referredType");
        elements(event, "analyticCharacteristic", "name");
        JsonNode characteristics = event.get("analyticCharacteristic");
        if (characteristics != null) {
            for (JsonNode characteristic : characteristics.values()) {
                if (!characteristic.hasNonNull("value")) {
                    throw missing("analyticCharacteristic.value");
                }
            }
        }
    }

    private static void reference(ObjectNode event, String name) {
        JsonNode reference = event.get(name);
        if (reference == null || reference.isNull()) {
            return;
        }
        if (!(reference instanceof ObjectNode object)) {
            throw ApiException.badRequest(name + " must be an object");
        }
        if (EventJson.scalar(object, "id").isEmpty()) {
            throw missing(name + ".id");
        }
    }

    private static void elements(ObjectNode event, String name, String... mandatory) {
        JsonNode array = event.get(name);
        if (array == null || array.isNull()) {
            return;
        }
        if (!array.isArray()) {
            throw ApiException.badRequest(name + " must be an array");
        }
        for (JsonNode element : array.values()) {
            if (!(element instanceof ObjectNode object)) {
                throw ApiException.badRequest(name + " must contain objects");
            }
            for (String attribute : mandatory) {
                if (EventJson.scalar(object, attribute).isEmpty()) {
                    throw missing(name + "." + attribute);
                }
            }
        }
    }

    private static ApiException missing(String attribute) {
        return ApiException.badRequest(attribute + " is mandatory");
    }
}
