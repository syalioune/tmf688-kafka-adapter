package com.syalioune.tmf688.adapter.domain;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import com.syalioune.tmf688.adapter.domain.EventFilter.Criterion;
import com.syalioune.tmf688.adapter.domain.EventFilter.Operator;

/**
 * Parses the TMF688 "basic filtering" grammar used in {@code Hub.query} and on {@code GET /event}:
 * <pre>
 * query     := criterion ( '&amp;' criterion )*
 * criterion := field ( '=' | '!=' ) value ( ',' value )*
 * </pre>
 * Example: {@code eventType=ProductCreateEvent,ProductDeleteEvent&domain=Commercial}.
 * Unknown fields are rejected rather than ignored, so a typo never turns into "subscribe to everything".
 */
public final class EventQueryParser {

    private EventQueryParser() {
    }

    /** Parses a hub query (JSON body value, not URL-encoded). */
    public static EventFilter parseHubQuery(String query) {
        // The query is stored in the connector config, where Connect expands ${provider:path:key} placeholders.
        if (query != null && query.contains("${")) {
            throw new InvalidQueryException("'${' is not allowed in a query");
        }
        return parse(query, Set.of(), false);
    }

    /** Parses a raw HTTP query string, skipping reserved parameters such as {@code limit}. */
    public static EventFilter parseRequestQuery(String rawQueryString, Set<String> reservedParams) {
        return parse(rawQueryString, reservedParams, true);
    }

    static EventFilter parse(String query, Set<String> ignored, boolean urlDecode) {
        List<Criterion> criteria = new ArrayList<>();
        for (Term term : terms(query, ignored, urlDecode)) {
            FilterField field = FilterField.fromAttribute(term.name()).orElseThrow(() -> new InvalidQueryException(
                    "Unsupported filter field '" + term.name() + "'. Supported: " + FilterField.supported()));
            criteria.add(new Criterion(field, term.negated() ? Operator.NE : Operator.EQ, term.values()));
        }
        return criteria.isEmpty() ? EventFilter.MATCH_ALL : new EventFilter(criteria);
    }

    /** One criterion of the grammar, before its name is resolved. */
    public record Term(String name, boolean negated, Set<String> values) {
    }

    static List<Term> terms(String query, Set<String> ignored, boolean urlDecode) {
        if (query == null || query.isBlank()) {
            return List.of();
        }
        List<Term> terms = new ArrayList<>();
        for (String rawPart : query.split("&")) {
            String part = urlDecode ? decode(rawPart) : rawPart;
            part = part.trim();
            if (part.isEmpty()) {
                continue;
            }
            int ne = part.indexOf("!=");
            int eq = part.indexOf('=');
            if (eq <= 0 && ne <= 0) {
                if (ignored.contains(part)) {
                    continue;
                }
                throw new InvalidQueryException("Malformed criterion '" + part + "': expected field=value[,value]");
            }
            boolean negated = ne > 0 && ne == eq - 1; // the first '=' belongs to "!="
            int opIndex = negated ? ne : eq;
            String name = part.substring(0, opIndex).trim();
            String rawValues = part.substring(opIndex + (negated ? 2 : 1));

            if (ignored.contains(name)) {
                continue;
            }
            Set<String> values = new LinkedHashSet<>();
            Arrays.stream(rawValues.split(",")).map(String::trim).filter(v -> !v.isEmpty()).forEach(values::add);
            if (values.isEmpty()) {
                throw new InvalidQueryException("No value given for field '" + name + "'");
            }
            terms.add(new Term(name, negated, values));
        }
        return terms;
    }

    private static String decode(String s) {
        try {
            return URLDecoder.decode(s, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new InvalidQueryException("Invalid URL encoding in query");
        }
    }

    public static final class InvalidQueryException extends RuntimeException {
        public InvalidQueryException(String message) {
            super(message);
        }
    }
}
