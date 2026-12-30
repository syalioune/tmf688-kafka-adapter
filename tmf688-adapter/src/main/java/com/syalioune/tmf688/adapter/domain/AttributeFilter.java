package com.syalioune.tmf688.adapter.domain;

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import tools.jackson.databind.JsonNode;

/**
 * TMF630 attribute filtering on first level attributes of a resource representation, with the grammar of
 * {@link EventQueryParser}: values of a criterion are OR'ed, criteria are AND'ed, and a missing attribute matches
 * only {@code !=}. Used on GET collections only; hub queries filter on record headers.
 */
public record AttributeFilter(List<EventQueryParser.Term> terms) implements Predicate<JsonNode> {

    @Override
    public boolean test(JsonNode resource) {
        return terms.stream().allMatch(term -> {
            JsonNode value = resource.get(term.name());
            boolean found = value != null && value.isValueNode() && !value.isNull()
                    && term.values().contains(value.asString().trim());
            return found != term.negated();
        });
    }

    /**
     * @param allowed attributes that may be filtered on; any other name is rejected
     * @param ignored query parameters handled elsewhere
     */
    public static AttributeFilter parse(String rawQueryString, Set<String> allowed, Set<String> ignored) {
        List<EventQueryParser.Term> terms = EventQueryParser.terms(rawQueryString, ignored, true);
        terms.stream().filter(term -> !allowed.contains(term.name())).findFirst().ifPresent(term -> {
            throw new EventQueryParser.InvalidQueryException("Unsupported filter field '" + term.name()
                    + "'. Supported: " + String.join(", ", allowed.stream().sorted().toList()));
        });
        return new AttributeFilter(terms);
    }
}
