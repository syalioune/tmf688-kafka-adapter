package com.syalioune.tmf688.adapter.security;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpMethod;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.idempotency.Idempotency;
import com.syalioune.tmf688.adapter.event.EventPublisher;
import com.syalioune.tmf688.adapter.event.EventReader;
import com.syalioune.tmf688.adapter.hub.HubService;
import com.syalioune.tmf688.adapter.registry.TopicService;

/** Which permission each operation requires. Only the status matters: 401/403 versus anything else. */
@WebMvcTest(properties = {"tmf688.security.enabled=true", "tmf688.security.issuer-uri=https://idp.example.com"})
@EnableConfigurationProperties(Tmf688Properties.class)
@Import({ApiPaths.class, SecurityConfiguration.class})
class AuthorizationRulesTest {

    private static final String T = ApiPaths.BASE + "/topic";

    private record Operation(HttpMethod method, String path, String authority) {
    }

    private static final List<Operation> OPERATIONS = List.of(
            new Operation(HttpMethod.GET, T, "tmf688:read"),
            new Operation(HttpMethod.GET, T + "/t", "tmf688:read"),
            new Operation(HttpMethod.GET, T + "/t/event", "tmf688:read"),
            new Operation(HttpMethod.HEAD, T + "/t/event", "tmf688:read"),
            new Operation(HttpMethod.GET, T + "/t/event/e", "tmf688:read"),
            new Operation(HttpMethod.POST, T + "/t/event", "tmf688:publish"),
            new Operation(HttpMethod.GET, T + "/t/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.HEAD, T + "/t/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.GET, T + "/t/hub/h", "tmf688:subscribe"),
            new Operation(HttpMethod.POST, T + "/t/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.DELETE, T + "/t/hub/h", "tmf688:subscribe"),
            new Operation(HttpMethod.POST, T, "tmf688:admin"),
            new Operation(HttpMethod.DELETE, T + "/t", "tmf688:admin"),
            new Operation(HttpMethod.GET, ApiPaths.BASE + "/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.POST, ApiPaths.BASE + "/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.GET, ApiPaths.BASE + "/hub/h", "tmf688:subscribe"),
            new Operation(HttpMethod.DELETE, ApiPaths.BASE + "/hub/h", "tmf688:subscribe"),
            // The alias of earlier releases must be protected exactly like the TMF path.
            new Operation(HttpMethod.GET, ApiPaths.LEGACY_BASE + "/topic", "tmf688:read"),
            new Operation(HttpMethod.POST, ApiPaths.LEGACY_BASE + "/topic", "tmf688:admin"),
            new Operation(HttpMethod.DELETE, ApiPaths.LEGACY_BASE + "/topic/t", "tmf688:admin"),
            new Operation(HttpMethod.POST, ApiPaths.LEGACY_BASE + "/topic/t/event", "tmf688:publish"),
            new Operation(HttpMethod.POST, ApiPaths.LEGACY_BASE + "/topic/t/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.POST, ApiPaths.LEGACY_BASE + "/hub", "tmf688:subscribe"),
            new Operation(HttpMethod.GET, "/actuator/prometheus", "tmf688:metrics"));

    @Autowired
    MockMvc mvc;
    @MockitoBean
    JwtDecoder decoder;
    @MockitoBean
    TopicService topics;
    @MockitoBean
    EventPublisher publisher;
    @MockitoBean
    EventReader reader;
    @MockitoBean
    Idempotency idempotency;
    @MockitoBean
    HubService hubs;

    @Test
    void anonymousCallsGetATmf401WithABearerChallenge() throws Exception {
        for (Operation op : OPERATIONS) {
            mvc.perform(request(op.method(), op.path())).andExpect(status().isUnauthorized())
                    .andExpect(header().string("WWW-Authenticate", startsWith("Bearer")));
        }
        mvc.perform(request(HttpMethod.GET, T)).andExpect(jsonPath("$['@type']").value("Error"));
    }

    @Test
    void eachOperationNeedsExactlyItsOwnAuthority() throws Exception {
        for (Operation op : OPERATIONS) {
            for (String granted : List.of("tmf688:read", "tmf688:publish", "tmf688:subscribe", "tmf688:admin",
                    "tmf688:metrics")) {
                int status = mvc.perform(request(op.method(), op.path())
                                .with(jwt().authorities(new SimpleGrantedAuthority(granted))))
                        .andReturn().getResponse().getStatus();
                if (granted.equals(op.authority())) {
                    assertThat(status).as("%s %s with %s", op.method(), op.path(), granted).isNotIn(401, 403);
                } else {
                    assertThat(status).as("%s %s with %s", op.method(), op.path(), granted).isEqualTo(403);
                }
            }
        }
    }
}
