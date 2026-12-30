package com.syalioune.tmf688.adapter.ui;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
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
        "tmf688.security.enabled=true", "tmf688.security.issuer-uri=https://idp.example.com:8443/realms/demo",
        "tmf688.ui.oidc.client-id=console", "tmf688.ui.oidc.extra-origins=https://login.example.com/ignored"})
@EnableConfigurationProperties(Tmf688Properties.class)
@Import({ApiPaths.class, SecurityConfiguration.class})
class UiSignInWebTest {

    @Autowired
    MockMvc mvc;
    @MockitoBean
    JwtDecoder decoder;

    @Test
    void settingsDescribeThePublicClient() throws Exception {
        mvc.perform(get("/ui/config.json")).andExpect(status().isOk())
                .andExpect(jsonPath("$.signIn.issuer").value("https://idp.example.com:8443/realms/demo"))
                .andExpect(jsonPath("$.signIn.clientId").value("console"))
                .andExpect(jsonPath("$.signIn.scope").value("openid profile"));
    }

    @Test
    void onlyTheProviderIsAddedToTheContentSecurityPolicy() throws Exception {
        mvc.perform(get("/ui/index.html")).andExpect(status().isOk())
                .andExpect(header().string("Content-Security-Policy", UiConfiguration.CONTENT_SECURITY_POLICY
                        + "; connect-src 'self' https://idp.example.com:8443 https://login.example.com"));
    }
}
