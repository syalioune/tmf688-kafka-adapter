package com.syalioune.tmf688.adapter.api;

import java.net.URI;

import org.springframework.http.ResponseEntity;

import com.syalioune.tmf688.adapter.idempotency.Idempotency;

final class IdempotentResponses {

    private IdempotentResponses() {
    }

    /** 201, flagged when it repeats the answer to an earlier request. */
    static <T> ResponseEntity<T> created(URI location, T body, boolean replayed) {
        var response = ResponseEntity.created(location);
        if (replayed) {
            response.header(Idempotency.REPLAYED_HEADER, "true");
        }
        return response.body(body);
    }
}
