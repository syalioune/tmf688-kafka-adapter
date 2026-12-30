package com.syalioune.tmf688.adapter.idempotency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.Principal;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

import tools.jackson.databind.json.JsonMapper;

class IdempotencyTest {

    /** Smallest correct store. */
    private static final class MapStore implements IdempotencyStore {
        private final Map<String, String> fingerprints = new HashMap<>();
        private final Map<String, Instant> completed = new HashMap<>();

        @Override
        public Claim claim(String id, String fingerprint, Instant now) {
            String known = fingerprints.putIfAbsent(id, fingerprint);
            if (known == null) {
                return new Claim(State.ACQUIRED, now);
            }
            State state = !known.equals(fingerprint) ? State.MISMATCH
                    : completed.containsKey(id) ? State.COMPLETED : State.IN_PROGRESS;
            return new Claim(state, completed.getOrDefault(id, now));
        }

        @Override
        public void complete(String id, String fingerprint, Instant createdAt) {
            completed.put(id, createdAt);
        }

        @Override
        public void release(String id) {
            fingerprints.remove(id);
        }
    }

    private final Idempotency idempotency = new Idempotency(new MapStore(), JsonMapper.builder().build(),
            new Binder(new MapConfigurationPropertySource(Map.of()))
                    .bindOrCreate("tmf688", Tmf688Properties.class));
    private final AtomicInteger executions = new AtomicInteger();

    private Idempotency.Result<String> run(Tenant tenant, Principal caller, String key, Object body) {
        return idempotency.execute(tenant, caller, "POST /topic", key, body,
                attempt -> {
                    executions.incrementAndGet();
                    return attempt.resourceId() + "@" + attempt.at();
                },
                attempt -> attempt.resourceId() + "@" + attempt.at());
    }

    private static Map<String, Object> body(String first, String second) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put(first, first);
        body.put(second, second);
        return body;
    }

    @Test
    void repeatsAreReplayedWhateverThePropertyOrder() {
        var original = run(Tenant.NONE, null, "k", body("a", "b"));
        var repeat = run(Tenant.NONE, null, "k", body("b", "a"));

        assertThat(executions).hasValue(1);
        assertThat(original.replayed()).isFalse();
        assertThat(repeat.replayed()).isTrue();
        assertThat(repeat.value()).isEqualTo(original.value());
    }

    @Test
    void aKeyCannotBeReusedForAnotherRequest() {
        run(Tenant.NONE, null, "k", body("a", "b"));

        assertThatThrownBy(() -> run(Tenant.NONE, null, "k", body("a", "c")))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status().value()).isEqualTo(422));
    }

    @Test
    void keysArePrivateToTenantAndCaller() {
        Principal alice = () -> "alice";
        var first = run(Tenant.NONE, null, "k", "x");

        assertThat(run(Tenant.NONE, alice, "k", "x").value()).isNotEqualTo(first.value());
        assertThat(run(new Tenant("acme", false), null, "k", "x").replayed()).isFalse();
        assertThat(executions).hasValue(3);
    }

    @Test
    void aFailedRequestFreesItsKeyAndKeepsTheResourceId() {
        String[] seen = new String[2];
        assertThatThrownBy(() -> idempotency.execute(Tenant.NONE, null, "op", "k", "x", attempt -> {
            seen[0] = attempt.resourceId();
            throw ApiException.unavailable("Kafka", null);
        }, attempt -> "")).isInstanceOf(ApiException.class);

        var retry = idempotency.execute(Tenant.NONE, null, "op", "k", "x", attempt -> {
            seen[1] = attempt.resourceId();
            return "done";
        }, attempt -> "");

        assertThat(retry.replayed()).isFalse();
        assertThat(seen[1]).isEqualTo(seen[0]);
    }

    @Test
    void withoutAKeyEveryRequestRuns() {
        run(Tenant.NONE, null, null, "x");
        run(Tenant.NONE, null, null, "x");

        assertThat(executions).hasValue(2);
    }

    @Test
    void rejectsUnusableKeys() {
        for (String key : new String[] {"", "with space", "é", "x".repeat(256)}) {
            assertThatThrownBy(() -> run(Tenant.NONE, null, key, "x")).as(key).hasMessageContaining("ASCII");
        }
    }
}
