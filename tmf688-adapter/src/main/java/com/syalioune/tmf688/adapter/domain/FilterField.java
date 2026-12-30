package com.syalioune.tmf688.adapter.domain;

import java.util.Arrays;
import java.util.Optional;

/** Event attributes that can be used in a hub query or a GET /event filter. Each maps to one Kafka header. */
public enum FilterField {

    EVENT_TYPE("eventType", TmfHeaders.EVENT_TYPE),
    DOMAIN("domain", TmfHeaders.DOMAIN),
    PRIORITY("priority", TmfHeaders.PRIORITY),
    CORRELATION_ID("correlationId", TmfHeaders.CORRELATION_ID),
    TITLE("title", TmfHeaders.TITLE);

    private final String attribute;
    private final String header;

    FilterField(String attribute, String header) {
        this.attribute = attribute;
        this.header = header;
    }

    /** Name of the attribute in the TMF Event JSON. */
    public String attribute() {
        return attribute;
    }

    /** Name of the Kafka record header carrying the attribute. */
    public String header() {
        return header;
    }

    public static Optional<FilterField> fromAttribute(String name) {
        return Arrays.stream(values()).filter(f -> f.attribute.equals(name)).findFirst();
    }

    public static String supported() {
        return String.join(", ", Arrays.stream(values()).map(FilterField::attribute).toList());
    }
}
