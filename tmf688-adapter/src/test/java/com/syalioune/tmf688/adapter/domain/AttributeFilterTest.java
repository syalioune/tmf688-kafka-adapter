package com.syalioune.tmf688.adapter.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Set;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class AttributeFilterTest {

    private static final JsonNode TOPIC =
            JsonMapper.builder().build().readTree("{\"name\":\"Alarm Paris\",\"id\":\"13\"}");

    private static AttributeFilter filter(String query) {
        return AttributeFilter.parse(query, Set.of("id", "name", "headerQuery"), Set.of("limit", "fields"));
    }

    @Test
    void valuesAreOredAndCriteriaAnded() {
        assertThat(filter("name=x,Alarm+Paris&id=13").test(TOPIC)).isTrue();
        assertThat(filter("name=Alarm%20Paris&id=14").test(TOPIC)).isFalse();
        assertThat(filter(null).test(TOPIC)).isTrue();
        assertThat(filter("limit=1&fields=name").test(TOPIC)).isTrue();
    }

    @Test
    void aMissingAttributeMatchesOnlyNegation() {
        assertThat(filter("headerQuery=a").test(TOPIC)).isFalse();
        assertThat(filter("headerQuery!=a").test(TOPIC)).isTrue();
    }

    @Test
    void unknownAttributesAreRejected() {
        assertThatThrownBy(() -> filter("nmae=x"))
                .isInstanceOf(EventQueryParser.InvalidQueryException.class).hasMessageContaining("nmae");
    }
}
