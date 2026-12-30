package com.syalioune.tmf688.adapter.hub;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.syalioune.tmf688.adapter.api.ApiException;
import com.syalioune.tmf688.adapter.config.Tmf688Properties;

class CallbackValidatorTest {

    private static InetAddress ip(String s) {
        try {
            return InetAddress.getByName(s); // literal IPs, no DNS lookup
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(e);
        }
    }

    private static CallbackValidator validator(boolean allowHttp, boolean blockPrivate, List<String> allowed,
                                               String resolvedIp) {
        return new CallbackValidator(new Tmf688Properties.Callback(allowHttp, blockPrivate, allowed),
                host -> new InetAddress[] {ip(resolvedIp)});
    }

    @Test
    void acceptsPublicHttpsCallback() {
        var v = validator(false, true, List.of(), "93.184.216.34");
        assertThat(v.validate("https://listener.example.com/tmf/events").getHost())
                .isEqualTo("listener.example.com");
    }

    @Test
    void rejectsHttpUnlessAllowed() {
        assertThatThrownBy(() -> validator(false, true, List.of(), "93.184.216.34").validate("http://a.example.com"))
                .isInstanceOf(ApiException.class);
        assertThat(validator(true, true, List.of(), "93.184.216.34").validate("http://a.example.com")).isNotNull();
    }

    @Test
    void rejectsInternalAddresses() {
        for (String internal : List.of("127.0.0.1", "10.1.2.3", "192.168.1.1", "169.254.169.254", "100.64.0.1",
                "::1", "fd00::1",
                "0.1.2.3", "192.0.0.1", "198.18.0.1", "240.0.0.1", "2002:7f00:1::", "64:ff9b::a9fe:a9fe")) {
            assertThatThrownBy(() -> validator(false, true, List.of(), internal).validate("https://x.example.com"))
                    .as(internal).isInstanceOf(ApiException.class);
        }
    }

    @Test
    void enforcesAllowList() {
        var v = validator(false, false, List.of("*.partner.example.com", "hooks.example.org"), "10.0.0.1");
        assertThat(v.validate("https://a.partner.example.com/cb")).isNotNull();
        assertThat(v.validate("https://hooks.example.org/cb")).isNotNull();
        assertThatThrownBy(() -> v.validate("https://evil.example.net/cb")).isInstanceOf(ApiException.class);
    }

    @Test
    void rejectsEmbeddedCredentials() {
        assertThatThrownBy(() -> validator(false, false, List.of(), "93.184.216.34")
                .validate("https://user:pass@listener.example.com/cb"))
                .isInstanceOf(ApiException.class);
    }
}
