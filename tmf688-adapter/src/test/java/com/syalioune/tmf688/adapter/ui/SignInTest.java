package com.syalioune.tmf688.adapter.ui;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

class SignInTest {

    @Test
    void needsSecurityAndAClientId() {
        assertThat(SignIn.from(props(Map.of()))).isEmpty();
        assertThat(SignIn.from(props(Map.of("tmf688.ui.oidc.client-id", "console")))).isEmpty();
        assertThat(SignIn.from(props(Map.of("tmf688.security.enabled", "true",
                "tmf688.security.issuer-uri", "https://idp.example.com", "tmf688.ui.oidc.client-id", " ")))).isEmpty();
    }

    @Test
    void rejectsASettingThatCannotWork() {
        assertThatThrownBy(() -> SignIn.from(props(Map.of("tmf688.security.enabled", "true",
                "tmf688.ui.oidc.client-id", "console")))).hasMessageContaining("issuer-uri");
        assertThatThrownBy(() -> SignIn.origins(props(Map.of("tmf688.security.enabled", "true",
                "tmf688.security.issuer-uri", "https://idp.example.com", "tmf688.ui.oidc.client-id", "console",
                "tmf688.ui.oidc.extra-origins", "login.example.com")))).hasMessageContaining("login.example.com");
    }

    private static Tmf688Properties props(Map<String, String> values) {
        return new Binder(new MapConfigurationPropertySource(values))
                .bindOrCreate("tmf688", Tmf688Properties.class);
    }
}
