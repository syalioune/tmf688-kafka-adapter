package com.syalioune.tmf688.adapter.idempotency;

import java.time.Instant;

/**
 * Remembers which write requests were made. A record holds a fingerprint and a timestamp, never request or response
 * content.
 */
public interface IdempotencyStore {

    enum State {
        /** The caller now owns the key and must {@code complete} or {@code release} it. */
        ACQUIRED,
        /** Another request with this key is running. */
        IN_PROGRESS,
        /** The key was used for a different request. */
        MISMATCH,
        /** The same request already succeeded. */
        COMPLETED
    }

    /** @param createdAt when the request that owns the key started */
    record Claim(State state, Instant createdAt) {
    }

    /** @param id digest of caller, operation and key */
    Claim claim(String id, String fingerprint, Instant now);

    void complete(String id, String fingerprint, Instant createdAt);

    /** Frees a key whose request failed, so that it can be retried. */
    void release(String id);
}
