package com.syalioune.tmf688.adapter.idempotency;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.Principal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.tenancy.Tenant;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * {@code Idempotency-Key} support for write requests.
 * <p>
 * A key is private to a tenant, an authenticated caller and an operation. The id of the resource a request creates is
 * derived from the key and the body, so that even a retry of a half finished request targets the same resource, and a
 * replayed response can be rebuilt without storing it.
 */
@Service
public class Idempotency {

    public static final String HEADER = "Idempotency-Key";
    public static final String REPLAYED_HEADER = "Idempotency-Replayed";

    /**
     * @param resourceId id to give to the created resource, null when the request carries no key
     * @param at         time of the original request
     */
    public record Attempt(String resourceId, Instant at) {
    }

    public record Result<T>(T value, boolean replayed) {
    }

    private static final Logger log = LoggerFactory.getLogger(Idempotency.class);
    private static final Pattern KEY = Pattern.compile("[\\x21-\\x7e]{1,255}");

    private final IdempotencyStore store;
    private final JsonMapper mapper;
    private final boolean enabled;

    public Idempotency(IdempotencyStore store, JsonMapper mapper, Tmf688Properties props) {
        this.store = store;
        this.mapper = mapper;
        this.enabled = props.idempotency().enabled();
    }

    /**
     * Runs {@code action} once per key.
     *
     * @param operation method and path of the request
     * @param request   body, compared between attempts regardless of property order and formatting
     * @param action    performs the write
     * @param replay    rebuilds the response of an already successful request, without side effects
     */
    public <T> Result<T> execute(Tenant tenant, Principal caller, String operation, String key, Object request,
                                 Function<Attempt, T> action, Function<Attempt, T> replay) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        if (!enabled || key == null) {
            return new Result<>(action.apply(new Attempt(null, now)), false);
        }
        if (!KEY.matcher(key).matches()) {
            throw ApiException.badRequest(HEADER + " must be 1 to 255 visible ASCII characters");
        }
        // JSON array encoding keeps the parts unambiguous.
        String id = sha256(mapper.writeValueAsString(new String[] {
                tenant.id(), caller == null ? null : caller.getName(), operation, key}));
        String fingerprint = sha256(mapper.writeValueAsString(canonical(mapper.valueToTree(request))));
        String resourceId = UUID.nameUUIDFromBytes((id + fingerprint).getBytes(StandardCharsets.UTF_8)).toString();

        IdempotencyStore.Claim claim = store.claim(id, fingerprint, now);
        Attempt attempt = new Attempt(resourceId, claim.createdAt());
        return switch (claim.state()) {
            case MISMATCH -> throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency key reused", HEADER + " was already used for a different request", null);
            case IN_PROGRESS -> throw new ApiException(HttpStatus.CONFLICT, "IDEMPOTENCY_IN_PROGRESS",
                    "Request in progress", "A request with this " + HEADER + " is still running, retry later", null);
            case COMPLETED -> new Result<>(replay.apply(attempt), true);
            case ACQUIRED -> new Result<>(run(id, fingerprint, attempt, action), false);
        };
    }

    private <T> T run(String id, String fingerprint, Attempt attempt, Function<Attempt, T> action) {
        T value;
        try {
            value = action.apply(attempt);
        } catch (RuntimeException e) {
            try {
                store.release(id);
            } catch (RuntimeException suppressed) {
                e.addSuppressed(suppressed); // the claim expires by itself
            }
            throw e;
        }
        try {
            store.complete(id, fingerprint, attempt.at());
        } catch (RuntimeException e) {
            // The write happened: report success. A later retry runs again against the same resource id.
            log.warn("Could not record a completed idempotent request", e);
        }
        return value;
    }

    private JsonNode canonical(JsonNode node) {
        if (node instanceof ObjectNode object) {
            Map<String, JsonNode> sorted = new TreeMap<>();
            object.properties().forEach(e -> sorted.put(e.getKey(), canonical(e.getValue())));
            ObjectNode result = mapper.createObjectNode();
            sorted.forEach(result::set);
            return result;
        }
        if (node instanceof ArrayNode array) {
            ArrayNode result = mapper.createArrayNode();
            array.forEach(item -> result.add(canonical(item)));
            return result;
        }
        return node;
    }

    private static String sha256(String value) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
