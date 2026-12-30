package com.syalioune.tmf688.adapter.api.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * TMF688 Hub resource. {@code status} is an extension field exposing the state of the backing
 * Kafka Connect connector (RUNNING, PAUSED, FAILED, UNASSIGNED); it is only filled on single-hub reads.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Hub(
        String id,
        String href,
        String callback,
        String query,
        String status,
        @JsonProperty("@type") String type,
        @JsonProperty("@baseType") String baseType,
        @JsonProperty("@schemaLocation") String schemaLocation) {
}
