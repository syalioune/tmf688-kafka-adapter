package com.syalioune.tmf688.adapter.api;

import org.springframework.http.HttpStatus;

/** Business error carrying the HTTP status and the TMF630 code/reason to return. */
public class ApiException extends RuntimeException {

    private final HttpStatus status;
    private final String code;
    private final String reason;

    public ApiException(HttpStatus status, String code, String reason, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.code = code;
        this.reason = reason;
    }

    public static ApiException notFound(String what, String id) {
        return new ApiException(HttpStatus.NOT_FOUND, "NOT_FOUND", what + " not found", what + " '" + id + "' does not exist", null);
    }

    public static ApiException badRequest(String message) {
        return new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "Invalid request", message, null);
    }

    public static ApiException forbidden(String message) {
        return new ApiException(HttpStatus.FORBIDDEN, "FORBIDDEN", "Forbidden", message, null);
    }

    public static ApiException quotaExceeded(String message) {
        return new ApiException(HttpStatus.FORBIDDEN, "QUOTA_EXCEEDED", "Quota exceeded", message, null);
    }

    public static ApiException conflict(String message) {
        return new ApiException(HttpStatus.CONFLICT, "CONFLICT", "Conflict", message, null);
    }

    public static ApiException unavailable(String dependency, Throwable cause) {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "DEPENDENCY_UNAVAILABLE",
                dependency + " unavailable", dependency + " is unavailable, retry later", cause);
    }

    public static ApiException badGateway(String dependency, String message, Throwable cause) {
        return new ApiException(HttpStatus.BAD_GATEWAY, "DEPENDENCY_ERROR", dependency + " rejected the request", message, cause);
    }

    public static ApiException tooLarge(String message, Throwable cause) {
        return new ApiException(HttpStatus.CONTENT_TOO_LARGE, "CONTENT_TOO_LARGE", "Content Too Large", message, cause);
    }

    public static ApiException busy(String message) {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "BUSY", "Server busy", message, null);
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }

    public String reason() {
        return reason;
    }
}
