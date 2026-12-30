package com.syalioune.tmf688.adapter.api;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Instant;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.idempotency.Idempotency;
import com.syalioune.tmf688.adapter.event.EventPublisher;
import com.syalioune.tmf688.adapter.event.EventReader;
import com.syalioune.tmf688.adapter.registry.TopicEntry;
import com.syalioune.tmf688.adapter.security.SecurityConfiguration;
import com.syalioune.tmf688.adapter.tenancy.Tenant;
import com.syalioune.tmf688.adapter.registry.TopicService;

@WebMvcTest(controllers = EventController.class, properties = "tmf688.api.max-request-size=100B")
@EnableConfigurationProperties(Tmf688Properties.class)
@Import({ApiPaths.class, SecurityConfiguration.class})
class EventApiWebTest {

    private static final String EVENTS = ApiPaths.BASE + "/topic/t-1/event";

    @Autowired
    MockMvc mvc;
    @MockitoBean
    TopicService topics;
    @MockitoBean
    EventPublisher publisher;
    @MockitoBean
    EventReader reader;
    @MockitoBean
    Idempotency idempotency;

    private TopicEntry topic() {
        TopicEntry topic = new TopicEntry("t-1", "t", null, null, "tmf688.t", Instant.now());
        when(topics.require(Tenant.NONE, "t-1")).thenReturn(topic);
        return topic;
    }

    @Test
    void standardMvcErrorsKeepTheirStatusAndUseTheTmfShape() throws Exception {
        mvc.perform(get(ApiPaths.BASE + "/nothing"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$['@type']").value("Error"));
        mvc.perform(put(EVENTS)).andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.status").value("405"));
        mvc.perform(post(EVENTS).contentType(MediaType.TEXT_PLAIN).content("x"))
                .andExpect(status().isUnsupportedMediaType());
        mvc.perform(get(EVENTS).param("limit", "abc")).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));
        mvc.perform(post(EVENTS).contentType(MediaType.APPLICATION_JSON).content("{"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void oversizedBodyIsRejected() throws Exception {
        mvc.perform(post(EVENTS).contentType(MediaType.APPLICATION_JSON).content("{\"a\":\"" + "x".repeat(200) + "\"}"))
                .andExpect(status().is(413))
                .andExpect(jsonPath("$.code").value("CONTENT_TOO_LARGE"));
    }

    @Test
    void unknownEventIdIsNotFound() throws Exception {
        TopicEntry topic = topic();
        when(reader.findById(topic, "e-1")).thenReturn(Optional.empty());
        mvc.perform(get(EVENTS + "/e-1")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.reason").value("Event not found"));
    }
}
