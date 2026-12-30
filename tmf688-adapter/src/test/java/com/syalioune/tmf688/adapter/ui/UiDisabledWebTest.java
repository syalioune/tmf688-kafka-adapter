package com.syalioune.tmf688.adapter.ui;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;

import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.security.SecurityConfiguration;

@WebMvcTest(controllers = UiController.class)
@EnableConfigurationProperties(Tmf688Properties.class)
@Import({ApiPaths.class, SecurityConfiguration.class})
class UiDisabledWebTest {

    @Autowired
    MockMvc mvc;

    @Test
    void nothingIsServedByDefault() throws Exception {
        for (String path : new String[] {"/ui", "/ui/index.html", "/ui/config.json"}) {
            mvc.perform(get(path)).andExpect(status().isNotFound());
        }
    }
}
