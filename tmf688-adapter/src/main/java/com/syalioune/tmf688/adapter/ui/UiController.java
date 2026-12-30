package com.syalioune.tmf688.adapter.ui;

import java.net.URI;

import com.fasterxml.jackson.annotation.JsonInclude;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.config.Tmf688Properties.TenantStrategy;

/** Entry point of the web console and the settings it needs before its first API call. */
@RestController
@ConditionalOnProperty(name = "tmf688.ui.enabled", havingValue = "true")
class UiController {

    /** Public, like the console files: nothing secret belongs here. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    record Settings(boolean securityEnabled, String tenantHeader, int defaultEventLimit, int maxEventLimit,
            SignIn signIn) {
    }

    private final Settings settings;

    UiController(Tmf688Properties props) {
        var tenancy = props.tenancy();
        String tenantHeader = tenancy.enabled() && tenancy.strategy() == TenantStrategy.HEADER
                ? tenancy.header() : null;
        this.settings = new Settings(props.security().enabled(), tenantHeader,
                props.events().defaultRetrieveLimit(), props.events().maxRetrieveLimit(),
                SignIn.from(props).orElse(null));
    }

    // Relative locations keep working behind a gateway that adds a path prefix.
    @GetMapping("/ui")
    ResponseEntity<Void> root() {
        return redirect("ui/index.html");
    }

    @GetMapping("/ui/")
    ResponseEntity<Void> slash() {
        return redirect("index.html");
    }

    @GetMapping("/ui/config.json")
    Settings settings() {
        return settings;
    }

    private static ResponseEntity<Void> redirect(String location) {
        return ResponseEntity.status(302).location(URI.create(location)).build();
    }
}
