package com.syalioune.tmf688.adapter.connect;

import java.util.Map;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;

/**
 * Confluent HTTP Sink (io.confluent.connect.http.HttpSinkConnector). Requires a Confluent licence beyond the trial.
 * Uses the Confluent reporter for HTTP-level failures (retries exhausted) in addition to the Connect DLQ.
 */
public class ConfluentHttpSinkConfigFactory extends AbstractHttpSinkConfigFactory {

    public static final String CONNECTOR_CLASS = "io.confluent.connect.http.HttpSinkConnector";

    public ConfluentHttpSinkConfigFactory(Tmf688Properties.Connect connect) {
        super(connect);
        if (connect.workerBootstrapServers() == null || connect.workerBootstrapServers().isBlank()) {
            throw new IllegalStateException(
                    "tmf688.connect.worker-bootstrap-servers is required with the confluent HTTP sink flavour");
        }
    }

    @Override
    protected void addHttpSink(Map<String, String> c, HubSpec spec) {
        String bootstrap = connect.workerBootstrapServers();
        c.put("connector.class", CONNECTOR_CLASS);
        c.put("http.api.url", spec.callback());
        c.put("request.method", "POST");
        c.put("headers", "Content-Type:application/json");
        c.put("request.body.format", "string");
        c.put("batch.max.size", "1");
        c.put("max.retries", Integer.toString(connect.maxRetries()));
        c.put("retry.backoff.ms", Long.toString(connect.retryBackoffMs()));
        c.put("behavior.on.error", "log");

        c.put("confluent.topic.bootstrap.servers", bootstrap);
        c.put("confluent.topic.replication.factor", Short.toString(connect.dlqReplicationFactor()));
        c.put("reporter.bootstrap.servers", bootstrap);
        c.put("reporter.error.topic.name", dlqTopic(spec) + ".http-errors");
        c.put("reporter.error.topic.replication.factor", Short.toString(connect.dlqReplicationFactor()));
        c.put("reporter.result.topic.name", dlqTopic(spec) + ".http-results");
        c.put("reporter.result.topic.replication.factor", Short.toString(connect.dlqReplicationFactor()));
    }
}
