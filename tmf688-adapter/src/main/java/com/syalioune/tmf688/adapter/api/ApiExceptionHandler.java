package com.syalioune.tmf688.adapter.api;

import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.MessageSourceResolvable;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.method.annotation.HandlerMethodValidationException;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import com.syalioune.tmf688.adapter.api.model.TmfError;
import com.syalioune.tmf688.adapter.domain.EventQueryParser.InvalidQueryException;

/**
 * Renders every error as a TMF630 {@code Error}. Standard Spring MVC failures (404, 405, 415, type mismatch, ...)
 * keep their own status through {@link ResponseEntityExceptionHandler}.
 */
@RestControllerAdvice
class ApiExceptionHandler extends ResponseEntityExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    ResponseEntity<TmfError> api(ApiException e) {
        if (e.status().is5xxServerError()) {
            log.warn("{}: {}", e.reason(), e.getMessage(), e.getCause());
        }
        return ResponseEntity.status(e.status())
                .body(TmfError.of(e.status().value(), e.code(), e.reason(), e.getMessage()));
    }

    @ExceptionHandler(InvalidQueryException.class)
    ResponseEntity<TmfError> invalidQuery(InvalidQueryException e) {
        return api(ApiException.badRequest(e.getMessage()));
    }

    /** PostgreSQL storage only. */
    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<TmfError> storage(DataAccessException e) {
        return api(ApiException.unavailable("Storage", e));
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<TmfError> unexpected(Exception e) {
        log.error("Unexpected error", e);
        var status = HttpStatus.INTERNAL_SERVER_ERROR;
        return ResponseEntity.status(status)
                .body(TmfError.of(status.value(), "INTERNAL_ERROR", "Internal error", "Unexpected error, see server logs"));
    }

    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException e,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        String message = e.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return error(headers, status, message);
    }

    @Override
    protected ResponseEntity<Object> handleHandlerMethodValidationException(HandlerMethodValidationException e,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        String message = e.getAllErrors().stream()
                .map(MessageSourceResolvable::getDefaultMessage)
                .collect(Collectors.joining("; "));
        return error(headers, status, message);
    }

    @Override
    protected ResponseEntity<Object> handleHttpMessageNotReadable(HttpMessageNotReadableException e,
            HttpHeaders headers, HttpStatusCode status, WebRequest request) {
        for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
            if (cause instanceof RequestSizeLimitFilter.TooLargeException) {
                return error(headers, HttpStatus.CONTENT_TOO_LARGE, cause.getMessage());
            }
        }
        return error(headers, status, "Malformed JSON body");
    }

    /** Funnel for every other exception handled by the base class. */
    @Override
    protected ResponseEntity<Object> handleExceptionInternal(Exception e, Object body, HttpHeaders headers,
            HttpStatusCode status, WebRequest request) {
        HttpStatus resolved = HttpStatus.valueOf(status.value());
        if (resolved.is5xxServerError()) {
            log.error("Request failed", e);
        }
        return error(headers, status, resolved.getReasonPhrase());
    }

    private static ResponseEntity<Object> error(HttpHeaders headers, HttpStatusCode status, String message) {
        HttpStatus resolved = HttpStatus.valueOf(status.value());
        String code = status.value() == 400 ? "INVALID_REQUEST" : resolved.name();
        return ResponseEntity.status(status)
                .headers(headers)
                .body(TmfError.of(status.value(), code, resolved.getReasonPhrase(), message));
    }
}
