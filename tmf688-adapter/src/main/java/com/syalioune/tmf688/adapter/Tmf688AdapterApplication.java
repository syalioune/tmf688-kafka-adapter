package com.syalioune.tmf688.adapter;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

// No default in-memory user: callers are either anonymous or authenticated by OIDC tokens.
@SpringBootApplication(excludeName = "org.springframework.boot.security.autoconfigure.UserDetailsServiceAutoConfiguration")
@ConfigurationPropertiesScan
public class Tmf688AdapterApplication {

    public static void main(String[] args) {
        SpringApplication.run(Tmf688AdapterApplication.class, args);
    }
}
