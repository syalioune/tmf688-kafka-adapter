package com.syalioune.tmf688.connect;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.header.Headers;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.Test;

class HeaderValueMatchesTest {

    private static SinkRecord record(Headers headers) {
        return new SinkRecord("t", 0, Schema.STRING_SCHEMA, "k", Schema.STRING_SCHEMA, "{}", 0L,
                null, null, headers);
    }

    private static HeaderValueMatches<SinkRecord> predicate(Map<String, String> config) {
        HeaderValueMatches<SinkRecord> p = new HeaderValueMatches<>();
        p.configure(config);
        return p;
    }

    @Test
    void matchesOneOfTheConfiguredValues() {
        var p = predicate(Map.of("header.name", "tmf.eventType", "values", "A, B"));
        assertThat(p.test(record(new ConnectHeaders().addString("tmf.eventType", "B")))).isTrue();
        assertThat(p.test(record(new ConnectHeaders().addString("tmf.eventType", "C")))).isFalse();
    }

    @Test
    void missingHeaderNeverMatches() {
        var p = predicate(Map.of("header.name", "tmf.eventType", "values", "A"));
        assertThat(p.test(record(new ConnectHeaders()))).isFalse();
        assertThat(p.test(record(new ConnectHeaders().addString("tmf.domain", "A")))).isFalse();
    }

    @Test
    void lastHeaderWins() {
        var headers = new ConnectHeaders().addString("tmf.eventType", "A").addString("tmf.eventType", "B");
        var p = predicate(Map.of("header.name", "tmf.eventType", "values", "A"));
        assertThat(p.test(record(headers))).isFalse();
    }

    @Test
    void supportsRawBytesAndIgnoreCase() {
        var headers = new ConnectHeaders().addBytes("tmf.domain", "Commercial".getBytes(StandardCharsets.UTF_8));
        var p = predicate(Map.of("header.name", "tmf.domain", "values", "commercial", "ignore.case", "true"));
        assertThat(p.test(record(headers))).isTrue();
    }

    @Test
    void rejectsBlankValues() {
        assertThatThrownBy(() -> predicate(Map.of("header.name", "h", "values", " , ")))
                .isInstanceOf(ConfigException.class);
    }
}
