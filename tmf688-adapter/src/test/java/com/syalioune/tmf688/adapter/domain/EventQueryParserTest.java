package com.syalioune.tmf688.adapter.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.syalioune.tmf688.adapter.domain.EventFilter.Operator;
import com.syalioune.tmf688.adapter.domain.EventQueryParser.InvalidQueryException;

class EventQueryParserTest {

    @Test
    void blankQueryMatchesEverything() {
        assertThat(EventQueryParser.parseHubQuery(null).isMatchAll()).isTrue();
        assertThat(EventQueryParser.parseHubQuery("  ").isMatchAll()).isTrue();
    }

    @Test
    void parsesOrValuesAndAndCriteria() {
        EventFilter f = EventQueryParser.parseHubQuery(
                "eventType = ProductCreateEvent, ProductDeleteEvent & domain=Commercial");

        assertThat(f.criteria()).hasSize(2);
        assertThat(f.criteria().get(0).field()).isEqualTo(FilterField.EVENT_TYPE);
        assertThat(f.criteria().get(0).operator()).isEqualTo(Operator.EQ);
        assertThat(f.criteria().get(0).values()).containsExactlyInAnyOrder("ProductCreateEvent", "ProductDeleteEvent");
        assertThat(f.criteria().get(1).field()).isEqualTo(FilterField.DOMAIN);
    }

    @Test
    void parsesNegation() {
        EventFilter f = EventQueryParser.parseHubQuery("priority!=5,6");
        assertThat(f.criteria().getFirst().operator()).isEqualTo(Operator.NE);
        assertThat(f.criteria().getFirst().values()).containsExactlyInAnyOrder("5", "6");
    }

    @Test
    void rejectsUnknownFieldsAndMissingValues() {
        assertThatThrownBy(() -> EventQueryParser.parseHubQuery("evenType=X"))
                .isInstanceOf(InvalidQueryException.class).hasMessageContaining("Unsupported filter field");
        assertThatThrownBy(() -> EventQueryParser.parseHubQuery("eventType="))
                .isInstanceOf(InvalidQueryException.class);
        assertThatThrownBy(() -> EventQueryParser.parseHubQuery("eventType"))
                .isInstanceOf(InvalidQueryException.class);
    }

    @Test
    void requestQueryIsUrlDecodedAndSkipsReservedParams() {
        EventFilter f = EventQueryParser.parseRequestQuery(
                "limit=10&eventType=ProductCreateEvent%2CProductDeleteEvent&title=Order%20created", Set.of("limit"));
        assertThat(f.criteria()).hasSize(2);
        assertThat(f.criteria().get(0).values()).containsExactlyInAnyOrder("ProductCreateEvent", "ProductDeleteEvent");
        assertThat(f.criteria().get(1).values()).containsExactly("Order created");
    }

    @Test
    void rejectsConnectConfigPlaceholdersAndBadEncoding() {
        assertThatThrownBy(() -> EventQueryParser.parseHubQuery("title=${file:/etc/secrets:password}"))
                .isInstanceOf(InvalidQueryException.class);
        assertThatThrownBy(() -> EventQueryParser.parseRequestQuery("title=%zz", Set.of()))
                .isInstanceOf(InvalidQueryException.class);
    }

    @Test
    void matchesOnHeaders() {
        EventFilter f = EventQueryParser.parseHubQuery("eventType=A,B&domain!=Internal");
        Map<String, String> ok = Map.of(TmfHeaders.EVENT_TYPE, "B", TmfHeaders.DOMAIN, "Commercial");
        Map<String, String> wrongType = Map.of(TmfHeaders.EVENT_TYPE, "C");
        Map<String, String> excluded = Map.of(TmfHeaders.EVENT_TYPE, "A", TmfHeaders.DOMAIN, "Internal");
        Map<String, String> noDomain = Map.of(TmfHeaders.EVENT_TYPE, "A");

        assertThat(f.matches(h -> Optional.ofNullable(ok.get(h)))).isTrue();
        assertThat(f.matches(h -> Optional.ofNullable(wrongType.get(h)))).isFalse();
        assertThat(f.matches(h -> Optional.ofNullable(excluded.get(h)))).isFalse();
        assertThat(f.matches(h -> Optional.ofNullable(noDomain.get(h)))).isTrue();
    }
}
