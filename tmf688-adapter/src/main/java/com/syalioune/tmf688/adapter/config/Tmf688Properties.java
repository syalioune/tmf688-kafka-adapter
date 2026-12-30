package com.syalioune.tmf688.adapter.config;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

@ConfigurationProperties("tmf688")
public record Tmf688Properties(
        @DefaultValue Api api,
        @DefaultValue Topics topics,
        @DefaultValue Events events,
        @DefaultValue Connect connect,
        @DefaultValue Callback callback,
        @DefaultValue Security security,
        @DefaultValue Tenancy tenancy,
        @DefaultValue Storage storage,
        @DefaultValue Idempotency idempotency,
        @DefaultValue Ui ui) {

    /** Opt-in web console under /ui/, served by the adapter itself. */
    public record Ui(
            @DefaultValue("false") boolean enabled,
            @DefaultValue UiOidc oidc) {
    }

    /** Sign-in of console users with the issuer of {@link Security}: authorization code flow with PKCE. */
    public record UiOidc(
            /* Public client (no secret) registered for the console; blank = users paste a token. */
            String clientId,
            /* Requested scopes, space separated. Some providers need offline_access to renew tokens. */
            @DefaultValue("openid profile") String scope,
            /* Origins of provider endpoints that are not on the issuer's origin. */
            List<String> extraOrigins) {

        public UiOidc {
            extraOrigins = extraOrigins == null ? List.of() : List.copyOf(extraOrigins);
        }
    }

    public enum StorageType { KAFKA, POSTGRES }

    /** Where the adapter keeps topic metadata, hubs and idempotency records. Events are always in Kafka. */
    public record Storage(
            @DefaultValue("kafka") StorageType type,
            @DefaultValue Postgres postgres) {
    }

    public record Postgres(
            /* JDBC URL, e.g. jdbc:postgresql://db:5432/tmf688 */
            String url,
            String username,
            String password,
            @DefaultValue("10") int maxPoolSize,
            @DefaultValue("5s") Duration connectionTimeout,
            /* Create missing tables at startup. */
            @DefaultValue("true") boolean initializeSchema,
            /* How often hubs and connectors are compared. */
            @DefaultValue("30s") Duration reconcileInterval,
            /* A hub still pending after this long is given up; keep it well above connect.read-timeout. */
            @DefaultValue("2m") Duration pendingTimeout) {
    }

    /** Idempotency-Key handling of POST requests. */
    public record Idempotency(
            @DefaultValue("true") boolean enabled,
            /* How long a key is remembered. */
            @DefaultValue("24h") Duration ttl,
            /* A request still running after this long no longer blocks its key. */
            @DefaultValue("2m") Duration claimTimeout,
            /* Kafka storage only. */
            @DefaultValue("tmf688.registry.idempotency") String topic,
            /* Kafka storage only: keys held in memory, the oldest are forgotten first. */
            @DefaultValue("100000") int maxEntries) {
    }

    /** Public URL used to build TMF {@code href} values (the gateway URL in production). */
    public record Api(
            @DefaultValue("http://localhost:8080") String publicBaseUrl,
            @DefaultValue("1MB") DataSize maxRequestSize) {
    }

    public record Topics(
            @DefaultValue("tmf688.") String kafkaPrefix,
            @DefaultValue("3") int partitions,
            @DefaultValue("1") short replicationFactor,
            @DefaultValue("tmf688.registry.topic") String registryTopic,
            /* TopicCreateEvent and TopicDeleteEvent, the source of the API level hubs. */
            @DefaultValue("tmf688.registry.notifications") String notificationTopic,
            @DefaultValue("1") short registryReplicationFactor,
            @DefaultValue("30s") Duration registryLoadTimeout,
            /* Deleting a TMF Topic only tombstones its metadata unless this is true. */
            @DefaultValue("false") boolean deleteKafkaTopic) {
    }

    public record Events(
            @DefaultValue("10s") Duration publishTimeout,
            @DefaultValue("50") int defaultRetrieveLimit,
            @DefaultValue("500") int maxRetrieveLimit,
            /* Records scanned per partition (from the end) when serving GET /event. */
            @DefaultValue("2000") int retrieveScanDepth,
            @DefaultValue("5s") Duration retrieveTimeout,
            /* GET /event requests served at once; each one opens a Kafka consumer. */
            @DefaultValue("8") int maxConcurrentReads,
            @DefaultValue("urn:tmf688:adapter") String cloudEventsSource) {
    }

    public enum HttpSinkFlavour { AIVEN, CONFLUENT }

    public record Connect(
            @DefaultValue("http://localhost:8083") URI url,
            @DefaultValue("aiven") HttpSinkFlavour flavour,
            @DefaultValue("tmf688-hub-") String connectorPrefix,
            @DefaultValue("1") int tasksMax,
            @DefaultValue("10") int maxRetries,
            @DefaultValue("3000") long retryBackoffMs,
            @DefaultValue("tmf688.dlq.") String dlqPrefix,
            @DefaultValue("1") short dlqReplicationFactor,
            @DefaultValue("5s") Duration connectTimeout,
            @DefaultValue("30s") Duration readTimeout,
            /* Kafka bootstrap servers as seen from the Connect workers (Confluent reporter/licence topics). */
            String workerBootstrapServers,
            /* Free-form properties merged into every hub connector config (auth headers, TLS, ...). */
            Map<String, String> extraConfig,
            /* Basic auth for the Connect REST API; unused when blank. */
            String username,
            String password) {

        public Connect {
            extraConfig = extraConfig == null ? Map.of() : Map.copyOf(extraConfig);
        }
    }

    /** Opt-in OIDC protection of the API (OAuth 2.0 resource server, JWT access tokens). */
    public record Security(
            @DefaultValue("false") boolean enabled,
            /* Expected "iss" claim; also used for discovery when jwk-set-uri is blank. */
            String issuerUri,
            /* Set when the adapter reaches the provider through another URL than the issuer. */
            String jwkSetUri,
            /* Expected "aud" claim; not checked when blank. */
            String audience,
            @DefaultValue("RS256") List<String> jwsAlgorithms,
            /* Claim listing the caller's permissions: a list or a space separated string; "a.b" reads nested claims. */
            @DefaultValue("scope") String authoritiesClaim,
            @DefaultValue Authorities authorities,
            /* Reachable without a token. */
            @DefaultValue({"/actuator/health/**", "/actuator/info", "/v3/api-docs/**", "/v3/api-docs.yaml",
                    "/swagger-ui/**", "/swagger-ui.html"}) List<String> publicPaths) {
    }

    /** Claim value required by each group of operations. */
    public record Authorities(
            /* GET topics and events */
            @DefaultValue("tmf688:read") String read,
            /* POST events */
            @DefaultValue("tmf688:publish") String publish,
            /* Everything under /hub, reads included: callback URLs can carry tokens. */
            @DefaultValue("tmf688:subscribe") String subscribe,
            /* Create and delete topics */
            @DefaultValue("tmf688:admin") String admin,
            /* Non public actuator endpoints, i.e. the Prometheus scrape */
            @DefaultValue("tmf688:metrics") String metrics) {
    }

    public enum TenantStrategy { CLAIM, HEADER }

    /** Opt-in multi-tenancy on a shared Kafka and Connect cluster. */
    public record Tenancy(
            @DefaultValue("false") boolean enabled,
            /* Ignored when the application defines its own TenantResolver bean. */
            @DefaultValue("claim") TenantStrategy strategy,
            /* Token claim holding the tenant id (claim strategy); "a.b" reads nested claims. */
            @DefaultValue("tenant") String claim,
            /* Request header holding the tenant id (header strategy). */
            @DefaultValue("X-Tenant-Id") String header,
            /* Owns the topics and hubs created while tenancy was disabled. */
            @DefaultValue("default") String defaultTenant,
            /* Reject tenants that are neither the default one nor listed under "tenants". */
            @DefaultValue("false") boolean requireKnown,
            /* Limits for tenants without their own. */
            @DefaultValue Quotas quotas,
            /* Per tenant settings, keyed by tenant id. */
            Map<String, TenantSettings> tenants) {

        /** Ids become part of connector and Kafka topic names. */
        private static final Pattern ID = Pattern.compile("[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?");

        public Tenancy {
            tenants = tenants == null ? Map.of() : Map.copyOf(tenants);
            if (enabled) {
                Stream.concat(Stream.of(defaultTenant), tenants.keySet().stream())
                        .filter(id -> !isValidId(id))
                        .findFirst()
                        .ifPresent(id -> {
                            throw new IllegalArgumentException("Invalid tenant id '" + id
                                    + "': use lower case letters, digits and inner hyphens, at most 63 characters");
                        });
            }
        }

        public static boolean isValidId(String id) {
            return id != null && ID.matcher(id).matches();
        }

        public boolean isKnown(String tenantId) {
            return defaultTenant.equals(tenantId) || tenants.containsKey(tenantId);
        }

        /** @return maximum number of topics of the tenant, 0 = unlimited */
        public int maxTopics(String tenantId) {
            TenantSettings own = tenants.get(tenantId);
            return own == null || own.maxTopics() == null ? quotas.maxTopics() : own.maxTopics();
        }

        /** @return maximum number of hubs of the tenant, 0 = unlimited */
        public int maxHubs(String tenantId) {
            TenantSettings own = tenants.get(tenantId);
            return own == null || own.maxHubs() == null ? quotas.maxHubs() : own.maxHubs();
        }

        public List<String> allowedHosts(String tenantId) {
            TenantSettings own = tenants.get(tenantId);
            return own == null ? List.of() : own.allowedHosts();
        }

        public Map<String, String> extraConfig(String tenantId) {
            TenantSettings own = tenants.get(tenantId);
            return own == null ? Map.of() : own.extraConfig();
        }
    }

    /** 0 = unlimited. */
    public record Quotas(
            @DefaultValue("0") int maxTopics,
            @DefaultValue("0") int maxHubs) {
    }

    public record TenantSettings(
            Integer maxTopics,
            Integer maxHubs,
            /* Further restricts tmf688.callback.allowed-hosts; empty = no extra restriction. */
            List<String> allowedHosts,
            /* Merged over tmf688.connect.extra-config in this tenant's hub connectors. */
            Map<String, String> extraConfig) {

        public TenantSettings {
            allowedHosts = allowedHosts == null ? List.of() : List.copyOf(allowedHosts);
            extraConfig = extraConfig == null ? Map.of() : Map.copyOf(extraConfig);
        }
    }

    public record Callback(
            @DefaultValue("false") boolean allowHttp,
            @DefaultValue("true") boolean blockPrivateNetworks,
            /* Exact host or "*.example.com" wildcard; empty = any host. */
            List<String> allowedHosts) {

        public Callback {
            allowedHosts = allowedHosts == null ? List.of() : List.copyOf(allowedHosts);
        }
    }
}
