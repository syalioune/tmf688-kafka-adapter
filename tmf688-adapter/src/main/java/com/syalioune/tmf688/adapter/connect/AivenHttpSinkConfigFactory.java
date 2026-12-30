package com.syalioune.tmf688.adapter.connect;

import java.util.Map;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

/**
 * Aiven HTTP sink (Apache-2.0): https://github.com/Aiven-Open/http-connector-for-apache-kafka.
 * Batching is disabled so every TMF listener call carries exactly one Event.
 */
public class AivenHttpSinkConfigFactory extends AbstractHttpSinkConfigFactory {

    public static final String CONNECTOR_CLASS = "io.aiven.kafka.connect.http.HttpSinkConnector";

    public AivenHttpSinkConfigFactory(Tmf688Properties.Connect connect) {
        super(connect);
    }

    @Override
    protected void addHttpSink(Map<String, String> c, HubSpec spec) {
        c.put("connector.class", CONNECTOR_CLASS);
        c.put("http.url", spec.callback());
        c.put("http.authorization.type", "none"); // override via tmf688.connect.extra-config for static/oauth2
        c.put("http.headers.content.type", "application/json");
        c.put("batching.enabled", "false");
        c.put("max.retries", Integer.toString(connect.maxRetries()));
        c.put("retry.backoff.ms", Long.toString(connect.retryBackoffMs()));
    }
}
