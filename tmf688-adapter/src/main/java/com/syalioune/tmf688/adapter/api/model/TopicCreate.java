package com.syalioune.tmf688.adapter.api.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * TMF688 Topic_Create. Absent attributes are left out when serialised, so that idempotency fingerprints do not change
 * when optional attributes are added.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TopicCreate(
        @NotBlank @Size(max = 180)
        @Pattern(regexp = "[A-Za-z0-9._\\- ]+", message = "letters, digits, '.', '_', '-' and spaces only")
        String name,
        String contentQuery,
        @Size(max = 2048) String headerQuery,
        @JsonProperty("@type") @Size(max = 255) String type,
        @JsonProperty("@baseType") @Size(max = 255) String baseType,
        @JsonProperty("@schemaLocation") @Size(max = 2048) String schemaLocation) {

    public TopicCreate(String name, String contentQuery, String headerQuery) {
        this(name, contentQuery, headerQuery, null, null, null);
    }
}
