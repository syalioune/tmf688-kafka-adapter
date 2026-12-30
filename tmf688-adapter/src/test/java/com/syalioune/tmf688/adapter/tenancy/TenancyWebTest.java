package com.syalioune.tmf688.adapter.tenancy;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.JwtRequestPostProcessor;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.idempotency.Idempotency;
import com.syalioune.tmf688.adapter.event.EventPublisher;
import com.syalioune.tmf688.adapter.event.EventReader;
import com.syalioune.tmf688.adapter.hub.HubService;
import com.syalioune.tmf688.adapter.registry.TopicService;
import com.syalioune.tmf688.adapter.security.SecurityConfiguration;

/** Which tenant a request gets from its token. */
@WebMvcTest(properties = {"tmf688.security.enabled=true", "tmf688.security.issuer-uri=https://idp.example.com",
        "tmf688.tenancy.enabled=true", "tmf688.tenancy.claim=org.id", "tmf688.tenancy.require-known=true",
        "tmf688.tenancy.tenants.acme.max-topics=1"})
@EnableConfigurationProperties(Tmf688Properties.class)
@Import({ApiPaths.class, SecurityConfiguration.class})
class TenancyWebTest {

    private static final String TOPICS = ApiPaths.BASE + "/topic";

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

    private static JwtRequestPostProcessor token(Map<String, Object> claims) {
        return jwt().jwt(j -> j.claims(c -> c.putAll(claims)))
                .authorities(new SimpleGrantedAuthority("tmf688:read"));
    }

    @Test
    void passesTheTenantOfTheTokenToTheServices() throws Exception {
        mvc.perform(get(TOPICS).with(token(Map.of("org", Map.of("id", "acme"))))).andExpect(status().isOk());
        verify(topics).list(new Tenant("acme", false));

        mvc.perform(get(TOPICS).with(token(Map.of("org.id", List.of("default"))))).andExpect(status().isOk());
        verify(topics).list(new Tenant("default", true));
    }

    @Test
    void theLegacyBasePathResolvesTheTenantToo() throws Exception {
        mvc.perform(get(ApiPaths.LEGACY_BASE + "/topic").with(token(Map.of("org.id", "acme"))))
                .andExpect(status().isOk());
        verify(topics).list(new Tenant("acme", false));
    }

    @Test
    void rejectsTokensWithoutAUsableTenant() throws Exception {
        for (Map<String, Object> claims : List.<Map<String, Object>>of(
                Map.of(),
                Map.of("org.id", "globex"),                    // not configured, require-known
                Map.of("org.id", "Not Valid"),
                Map.of("org.id", List.of("acme", "default")))) { // ambiguous
            mvc.perform(get(TOPICS).with(token(claims)).header("X-Tenant-Id", "acme"))
                    .andExpect(status().isForbidden())
                    .andExpect(jsonPath("$.code").value("FORBIDDEN"));
        }
        verifyNoInteractions(topics);
    }
}
