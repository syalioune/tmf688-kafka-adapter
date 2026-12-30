package com.syalioune.tmf688.connect;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.transforms.predicates.Predicate;

/**
 * Kafka Connect predicate: true when the record carries header {@code header.name} whose string value is one of
 * {@code values}. A missing or null header never matches.
 *
 * <p>Combined with the built-in {@code org.apache.kafka.connect.transforms.Filter} SMT:
 * <ul>
 *     <li>{@code negate=true}  → keep only matching records (TMF query {@code field=v1,v2})</li>
 *     <li>{@code negate=false} → drop matching records (TMF query {@code field!=v1,v2})</li>
 * </ul>
 * Only headers are read, so the record value is never deserialised.
 */
public class HeaderValueMatches<R extends ConnectRecord<R>> implements Predicate<R> {

    public static final String HEADER_NAME_CONFIG = "header.name";
    public static final String VALUES_CONFIG = "values";
    public static final String IGNORE_CASE_CONFIG = "ignore.case";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(HEADER_NAME_CONFIG, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE,
                    new ConfigDef.NonEmptyString(), ConfigDef.Importance.HIGH,
                    "Name of the record header to test.")
            .define(VALUES_CONFIG, ConfigDef.Type.LIST, ConfigDef.NO_DEFAULT_VALUE,
                    ConfigDef.Importance.HIGH,
                    "Comma-separated list of accepted header values (OR semantics).")
            .define(IGNORE_CASE_CONFIG, ConfigDef.Type.BOOLEAN, false, ConfigDef.Importance.LOW,
                    "Compare values case-insensitively.");

    private String headerName;
    private Set<String> values;
    private boolean ignoreCase;

    @Override
    public void configure(Map<String, ?> configs) {
        AbstractConfig config = new AbstractConfig(CONFIG_DEF, configs);
        this.headerName = config.getString(HEADER_NAME_CONFIG);
        this.ignoreCase = config.getBoolean(IGNORE_CASE_CONFIG);
        List<String> raw = config.getList(VALUES_CONFIG);
        if (raw == null || raw.isEmpty()) {
            throw new ConfigException(VALUES_CONFIG, raw, "At least one value is required");
        }
        Set<String> normalised = new LinkedHashSet<>();
        for (String v : raw) {
            String trimmed = v.trim();
            if (!trimmed.isEmpty()) {
                normalised.add(normalise(trimmed));
            }
        }
        if (normalised.isEmpty()) {
            throw new ConfigException(VALUES_CONFIG, raw, "At least one non-blank value is required");
        }
        this.values = Collections.unmodifiableSet(normalised);
    }

    @Override
    public boolean test(R record) {
        if (record == null || record.headers() == null) {
            return false;
        }
        // Last header wins, consistent with how producers overwrite a logical header.
        Header header = record.headers().lastWithName(headerName);
        if (header == null || header.value() == null) {
            return false;
        }
        Object value = header.value();
        String asString = value instanceof byte[] bytes
                ? new String(bytes, java.nio.charset.StandardCharsets.UTF_8)
                : String.valueOf(value);
        return values.contains(normalise(asString.trim()));
    }

    private String normalise(String s) {
        return ignoreCase ? s.toLowerCase(java.util.Locale.ROOT) : s;
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public void close() {
        // nothing to release
    }

    @Override
    public String toString() {
        return "HeaderValueMatches{header=" + headerName + ", values=" + values + ", ignoreCase=" + ignoreCase + '}';
    }
}
