package com.syalioune.tmf688.adapter.ui;

import java.net.URI;
import java.util.LinkedHashSet;
import java.util.Optional;
import java.util.Set;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

/** What the console needs to sign users in as a public OIDC client. Published in {@code config.json}. */
record SignIn(String issuer, String clientId, String scope) {

    /** Empty unless security is on and a client id is set: the console then asks for a pasted token. */
    static Optional<SignIn> from(Tmf688Properties props) {
        var oidc = props.ui().oidc();
        if (!props.security().enabled() || isBlank(oidc.clientId())) {
            return Optional.empty();
        }
        if (isBlank(props.security().issuerUri())) {
            throw new IllegalStateException("tmf688.security.issuer-uri is required by tmf688.ui.oidc.client-id");
        }
        return Optional.of(new SignIn(props.security().issuerUri(), oidc.clientId(), oidc.scope()));
    }

    /** Origins the browser calls for discovery and tokens, for the Content Security Policy. */
    static Set<String> origins(Tmf688Properties props) {
        Set<String> origins = new LinkedHashSet<>();
        from(props).ifPresent(signIn -> {
            origins.add(origin(signIn.issuer()));
            props.ui().oidc().extraOrigins().forEach(url -> origins.add(origin(url)));
        });
        return origins;
    }

    private static String origin(String url) {
        URI uri = URI.create(url.strip());
        if (uri.getHost() == null || !("https".equals(uri.getScheme()) || "http".equals(uri.getScheme()))) {
            throw new IllegalStateException("Not an http(s) URL, console sign-in cannot use it: " + url);
        }
        return uri.getScheme() + "://" + uri.getHost() + (uri.getPort() == -1 ? "" : ":" + uri.getPort());
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
