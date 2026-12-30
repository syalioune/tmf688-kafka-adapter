package com.syalioune.tmf688.adapter.api.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/** TMF688 Topic resource. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Topic(
        String id,
        String href,
        String name,
        String contentQuery,
        String headerQuery,
        @JsonProperty("@type") String type,
        @JsonProperty("@baseType") String baseType,
        @JsonProperty("@schemaLocation") String schemaLocation) {
}
