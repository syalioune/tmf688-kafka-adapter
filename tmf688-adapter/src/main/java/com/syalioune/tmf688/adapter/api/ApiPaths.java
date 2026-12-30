package com.syalioune.tmf688.adapter.api;

import java.nio.charset.StandardCharsets;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

import org.springframework.stereotype.Component;
import org.springframework.web.util.UriUtils;

/** Builds TMF hrefs from the configured public base URL. */
@Component
public class ApiPaths {

    public static final String BASE = "/tmf-api/event/v4";
    /** Base path of earlier releases, still served as an alias. */
    public static final String LEGACY_BASE = "/tmf-api/eventManagement/v4";

    private final String root;

    public ApiPaths(Tmf688Properties props) {
        String base = props.api().publicBaseUrl();
        this.root = (base.endsWith("/") ? base.substring(0, base.length() - 1) : base) + BASE;
    }

    public String topic(String topicId) {
        return root + "/topic/" + topicId;
    }

    public String event(String topicId, String eventId) {
        // The event id may be client supplied, so it is encoded as a path segment.
        return topic(topicId) + "/event/" + UriUtils.encodePathSegment(eventId, StandardCharsets.UTF_8);
    }

    /** @param topicId null for an API level hub */
    public String hub(String topicId, String hubId) {
        return (topicId == null ? root : topic(topicId)) + "/hub/" + hubId;
    }
}
