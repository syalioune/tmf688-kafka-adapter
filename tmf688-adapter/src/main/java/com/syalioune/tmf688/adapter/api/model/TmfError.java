package com.syalioune.tmf688.adapter.api.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/** TMF630 Error representation. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record TmfError(
        String code,
        String reason,
        String message,
        String status,
        @JsonProperty("@type") String type) {

    public static TmfError of(int status, String code, String reason, String message) {
        return new TmfError(code, reason, message, Integer.toString(status), "Error");
    }
}
