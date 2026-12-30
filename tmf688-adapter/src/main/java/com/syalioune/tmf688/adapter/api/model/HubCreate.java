package com.syalioune.tmf688.adapter.api.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * TMF688 Hub_Create: listener callback URL and optional basic-filter query. Absent attributes are left out when
 * serialised, so that idempotency fingerprints do not change when optional attributes are added.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record HubCreate(
        @NotBlank @Size(max = 2048) String callback,
        @Size(max = 2048) String query,
        @JsonProperty("@type") @Size(max = 255) String type,
        @JsonProperty("@baseType") @Size(max = 255) String baseType,
        @JsonProperty("@schemaLocation") @Size(max = 2048) String schemaLocation) {

    public HubCreate(String callback, String query) {
        this(callback, query, null, null, null);
    }
}
