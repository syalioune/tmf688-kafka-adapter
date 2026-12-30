package com.syalioune.tmf688.adapter.event;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.syalioune.tmf688.adapter.api.ApiException;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/** TMF688B: attributes that are mandatory when their parent is present. */
class EventConformanceTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private static ObjectNode event(String json) {
        return (ObjectNode) JSON.readTree(json);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            {"source":{}}                                          | source.id
            {"source":"s-1"}                                       | source must be an object
            {"reportingSystem":{"name":"n"}}                       | reportingSystem.id
            {"relatedParty":{"id":"p"}}                            | relatedParty must be an array
            {"relatedParty":["p"]}                                 | relatedParty must contain objects
            {"relatedParty":[{"@referredType":"Individual"}]}      | relatedParty.id
            {"relatedParty":[{"id":"p"}]}                          | relatedParty.@referredType
            {"analyticCharacteristic":[{"value":1}]}               | analyticCharacteristic.name
            {"analyticCharacteristic":[{"name":"n"}]}              | analyticCharacteristic.value
            {"analyticCharacteristic":[{"name":"n","value":null}]} | analyticCharacteristic.value
            """)
    void incompleteSubResourcesAreRejected(String json, String message) {
        assertThatThrownBy(() -> EventConformance.check(event(json)))
                .isInstanceOf(ApiException.class).hasMessageContaining(message);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{}",
            "{\"source\":null,\"relatedParty\":[]}",
            "{\"source\":{\"id\":\"s\"},\"reportingSystem\":{\"id\":\"r\"}}",
            "{\"relatedParty\":[{\"id\":\"p\",\"@referredType\":\"Individual\"}]}",
            "{\"analyticCharacteristic\":[{\"name\":\"n\",\"value\":{\"any\":true}}]}"})
    void completeOrAbsentSubResourcesPass(String json) {
        assertThatCode(() -> EventConformance.check(event(json))).doesNotThrowAnyException();
    }
}
