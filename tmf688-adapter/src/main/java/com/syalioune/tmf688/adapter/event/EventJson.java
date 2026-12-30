package com.syalioune.tmf688.adapter.event;

import java.util.Optional;

import tools.jackson.databind.JsonNode;

/** Helpers to read scalar TMF Event attributes from a JSON tree. */
final class EventJson {

    private EventJson() {
    }

    /** Scalar attribute as a trimmed string; empty when absent, null, blank or not a scalar. */
    static Optional<String> scalar(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || v.isNull() || !v.isValueNode()) {
            return Optional.empty();
        }
        String s = v.asString().trim();
        return s.isEmpty() ? Optional.empty() : Optional.of(s);
    }
}
