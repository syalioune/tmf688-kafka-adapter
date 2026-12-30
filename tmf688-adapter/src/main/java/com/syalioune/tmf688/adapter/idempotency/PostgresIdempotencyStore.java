package com.syalioune.tmf688.adapter.idempotency;

import java.sql.Timestamp;
import java.time.Instant;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.storage.ConditionalOnPostgresStorage;
import com.syalioune.tmf688.adapter.storage.Database;

/** Atomic across instances: exactly one of two concurrent requests with the same key is executed. */
@Component
@ConditionalOnPostgresStorage
class PostgresIdempotencyStore implements IdempotencyStore {

    private record Stored(String fingerprint, boolean completed, Instant createdAt) {
    }

    private final JdbcClient jdbc;
    private final Tmf688Properties.Idempotency config;

    PostgresIdempotencyStore(Database database, Tmf688Properties props) {
        this.jdbc = database.jdbc();
        this.config = props.idempotency();
    }

    @Override
    public Claim claim(String id, String fingerprint, Instant now) {
        for (int attempt = 0; attempt < 3; attempt++) {
            // Takes the key when it is new or its record expired; one statement, hence atomic.
            int taken = jdbc.sql("""
                            INSERT INTO tmf688_idempotency (id, fingerprint, completed, created_at, expires_at)
                            VALUES (:id, :fingerprint, false, :createdAt, :expiresAt)
                            ON CONFLICT (id) DO UPDATE SET fingerprint = excluded.fingerprint, completed = false,
                                created_at = excluded.created_at, expires_at = excluded.expires_at
                            WHERE tmf688_idempotency.expires_at <= excluded.created_at
                            """)
                    .param("id", id)
                    .param("fingerprint", fingerprint)
                    .param("createdAt", Timestamp.from(now))
                    .param("expiresAt", Timestamp.from(now.plus(config.claimTimeout())))
                    .update();
            if (taken == 1) {
                return new Claim(State.ACQUIRED, now);
            }
            var stored = jdbc.sql("SELECT fingerprint, completed, created_at FROM tmf688_idempotency WHERE id = ?")
                    .param(id)
                    .query((rs, row) -> new Stored(rs.getString(1), rs.getBoolean(2), rs.getTimestamp(3).toInstant()))
                    .optional();
            if (stored.isPresent()) {
                Stored s = stored.get();
                State state = !s.fingerprint().equals(fingerprint) ? State.MISMATCH
                        : s.completed() ? State.COMPLETED : State.IN_PROGRESS;
                return new Claim(state, s.createdAt());
            }
            // Released between the two statements: try again.
        }
        throw ApiException.unavailable("Storage", null);
    }

    @Override
    public void complete(String id, String fingerprint, Instant createdAt) {
        jdbc.sql("UPDATE tmf688_idempotency SET completed = true, expires_at = ? WHERE id = ? AND fingerprint = ?")
                .param(Timestamp.from(createdAt.plus(config.ttl())))
                .param(id)
                .param(fingerprint)
                .update();
    }

    @Override
    public void release(String id) {
        jdbc.sql("DELETE FROM tmf688_idempotency WHERE id = ? AND NOT completed").param(id).update();
    }
}
