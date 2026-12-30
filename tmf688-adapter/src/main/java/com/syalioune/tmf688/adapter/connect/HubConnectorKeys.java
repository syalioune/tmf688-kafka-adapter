package com.syalioune.tmf688.adapter.connect;

/**
 * Extra keys stored in each hub connector config. Kafka Connect persists them in its config topic,
 * which makes the Connect cluster the single source of truth for hubs.
 */
public final class HubConnectorKeys {

    public static final String HUB_ID = "tmf688.hub.id";
    public static final String TOPIC_ID = "tmf688.hub.topic.id";
    public static final String CALLBACK = "tmf688.hub.callback";
    public static final String QUERY = "tmf688.hub.query";
    /** Absent on hubs created while multi-tenancy was disabled. */
    public static final String TENANT = "tmf688.hub.tenant";
    /** The TMF {@code @type}, {@code @baseType} and {@code @schemaLocation} given at creation, absent otherwise. */
    public static final String TYPE = "tmf688.hub.type";
    public static final String BASE_TYPE = "tmf688.hub.base-type";
    public static final String SCHEMA_LOCATION = "tmf688.hub.schema-location";

    /** FQCN of the predicate shipped in the tmf688-connect-smt module. */
    public static final String HEADER_PREDICATE_CLASS = "com.syalioune.tmf688.connect.HeaderValueMatches";
    public static final String FILTER_SMT_CLASS = "org.apache.kafka.connect.transforms.Filter";
    public static final String STRING_CONVERTER = "org.apache.kafka.connect.storage.StringConverter";

    private HubConnectorKeys() {
    }
}
