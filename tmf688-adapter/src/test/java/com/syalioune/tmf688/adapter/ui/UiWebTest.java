package com.syalioune.tmf688.adapter.ui;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import com.syalioune.tmf688.adapter.api.ApiPaths;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.security.SecurityConfiguration;

@WebMvcTest(controllers = UiController.class, properties = {"tmf688.ui.enabled=true",
        "tmf688.security.enabled=true", "tmf688.security.issuer-uri=https://idp.example.com",
        "tmf688.tenancy.enabled=true", "tmf688.tenancy.strategy=header"})
@EnableConfigurationProperties(Tmf688Properties.class)
@Import({ApiPaths.class, SecurityConfiguration.class})
class UiWebTest {

    @Autowired
    MockMvc mvc;
    @MockitoBean
    JwtDecoder decoder;

    @Test
    void consoleIsReachableWithoutATokenAndLockedDown() throws Exception {
        for (String file : new String[] {"/ui/index.html", "/ui/app.js", "/ui/oidc.js", "/ui/app.css"}) {
            mvc.perform(get(file)).andExpect(status().isOk())
                    .andExpect(header().string("Content-Security-Policy",
                            UiConfiguration.CONTENT_SECURITY_POLICY));
        }
        mvc.perform(get("/ui/index.html")).andExpect(content().string(containsString("TMF688 console")));
        mvc.perform(get("/ui")).andExpect(status().isFound())
                .andExpect(header().string("Location", "ui/index.html"));
        mvc.perform(get("/ui/")).andExpect(status().isFound())
                .andExpect(header().string("Location", "index.html"));
    }

    @Test
    void settingsTellTheConsoleWhatToAskFor() throws Exception {
        mvc.perform(get("/ui/config.json")).andExpect(status().isOk())
                .andExpect(jsonPath("$.securityEnabled").value(true))
                .andExpect(jsonPath("$.tenantHeader").value("X-Tenant-Id"))
                .andExpect(jsonPath("$.signIn").doesNotExist())
                .andExpect(jsonPath("$.maxEventLimit").value(500));
    }

    @Test
    void onlyReadingTheConsoleIsPublic() throws Exception {
        mvc.perform(post("/ui/config.json")).andExpect(status().isUnauthorized());
        mvc.perform(get(ApiPaths.BASE + "/topic")).andExpect(status().isUnauthorized());
    }
}
