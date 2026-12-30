package com.syalioune.tmf688.adapter.domain;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Parsed basic filter: criteria are AND'ed, the values of one criterion are OR'ed.
 * Evaluated on Kafka headers, both in the adapter (GET /event) and, once translated, in Connect (hubs).
 */
public record EventFilter(List<Criterion> criteria) {

    public static final EventFilter MATCH_ALL = new EventFilter(List.of());

    public EventFilter {
        criteria = List.copyOf(criteria);
    }

    public boolean isMatchAll() {
        return criteria.isEmpty();
    }

    /** @param headerLookup returns the header value for a header name, empty when absent */
    public boolean matches(Function<String, Optional<String>> headerLookup) {
        for (Criterion c : criteria) {
            if (!c.matches(headerLookup.apply(c.field().header()))) {
                return false;
            }
        }
        return true;
    }

    public record Criterion(FilterField field, Operator operator, Set<String> values) {

        public Criterion {
            values = Set.copyOf(values);
            if (values.isEmpty()) {
                throw new IllegalArgumentException("criterion needs at least one value");
            }
        }

        boolean matches(Optional<String> headerValue) {
            boolean in = headerValue.map(String::trim).filter(values::contains).isPresent();
            return operator == Operator.EQ ? in : !in;
        }
    }

    public enum Operator {
        /** field=v1,v2 → keep events whose field is one of the values. */
        EQ,
        /** field!=v1,v2 → keep events whose field is none of the values (or absent). */
        NE
    }
}
