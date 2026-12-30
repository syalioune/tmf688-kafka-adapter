package com.syalioune.tmf688.adapter.hub;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.connect.ConnectClient;
import com.syalioune.tmf688.adapter.connect.HttpSinkConfigFactory;
import com.syalioune.tmf688.adapter.connect.HubSpec;
import com.syalioune.tmf688.adapter.domain.EventQueryParser;
import com.syalioune.tmf688.adapter.registry.TopicEntry;
import com.syalioune.tmf688.adapter.registry.TopicStore;
import com.syalioune.tmf688.adapter.storage.ConditionalOnPostgresStorage;
import com.syalioune.tmf688.adapter.storage.Database;

/**
 * Periodically makes Kafka Connect agree with the hub table and drops expired idempotency records. Safe to run on
 * every instance: each hub is handled under a row lock.
 * <p>
 * Connectors without a row are left alone: they may belong to a deployment using Kafka storage.
 */
@Component
@ConditionalOnPostgresStorage
public class PostgresMaintenance implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PostgresMaintenance.class);

    private final PostgresHubStore hubs;
    private final Database database;
    private final ConnectClient connect;
    private final HttpSinkConfigFactory configFactory;
    private final CallbackValidator callbackValidator;
    private final TopicStore topics;
    private final Tmf688Properties props;
    private ScheduledExecutorService scheduler;

    PostgresMaintenance(PostgresHubStore hubs, Database database, ConnectClient connect,
                        HttpSinkConfigFactory configFactory, CallbackValidator callbackValidator, TopicStore topics,
                        Tmf688Properties props) {
        this.hubs = hubs;
        this.database = database;
        this.connect = connect;
        this.configFactory = configFactory;
        this.callbackValidator = callbackValidator;
        this.topics = topics;
        this.props = props;
    }

    /** One pass. */
    public void run() {
        database.jdbc().sql("DELETE FROM tmf688_idempotency WHERE expires_at < now()").update();
        hubs.expirePending(props.storage().postgres().pendingTimeout());
        var rows = hubs.rows();
        if (rows.isEmpty()) {
            return;
        }
        Set<String> connectors = connect.listConnectorConfigs().keySet();
        for (PostgresHubStore.Row row : rows) {
            boolean converged = row.state().equals("PENDING")
                    || (row.state().equals("ACTIVE") && connectors.contains(row.connectorName()));
            if (converged) {
                continue;
            }
            try {
                database.transactions().executeWithoutResult(
                        status -> hubs.lock(row.connectorName()).ifPresent(this::reconcile));
            } catch (RuntimeException e) {
                log.warn("Could not reconcile hub {}", row.hubId(), e);
            }
        }
    }

    private void reconcile(PostgresHubStore.Row row) {
        switch (row.state()) {
            case "FAILED", "DELETING" -> {
                connect.deleteConnector(row.connectorName());
                hubs.remove(row.connectorName(), row.state());
                log.info("Hub {} removed ({})", row.hubId(), row.state());
            }
            case "ACTIVE" -> restore(row);
            default -> {
            }
        }
    }

    private void restore(PostgresHubStore.Row row) {
        if (connect.getConnectorConfig(row.connectorName()).isPresent()) {
            return;
        }
        TopicEntry topic = row.topicId().isEmpty()
                ? TopicEntry.notifications(props.topics().notificationTopic())
                : topics.findById(row.topicId()).orElse(null);
        if (topic == null) {
            log.warn("Hub {} has no connector and its topic {} no longer exists", row.hubId(), row.topicId());
            return;
        }
        // The allow lists may have changed since the hub was created.
        var tenancy = props.tenancy();
        boolean tenant = row.tenant() != null;
        if (tenant) {
            callbackValidator.validate(row.callback(), tenancy.allowedHosts(row.tenant()));
        } else {
            callbackValidator.validate(row.callback());
        }
        Map<String, String> config = configFactory.build(new HubSpec(row.hubId(), row.connectorName(), topic,
                row.callback(), row.query(), EventQueryParser.parseHubQuery(row.query()), row.tenant(),
                tenant ? tenancy.extraConfig(row.tenant()) : Map.of(), row.metadata()));
        connect.putConnectorConfig(row.connectorName(), config);
        log.warn("Connector of hub {} was missing and has been recreated", row.hubId());
    }

    @Override
    public synchronized void start() {
        long millis = props.storage().postgres().reconcileInterval().toMillis();
        scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("tmf688-maintenance").factory());
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                run();
            } catch (RuntimeException e) {
                log.warn("Maintenance pass failed, retrying later", e);
            }
        }, millis, millis, TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
    }

    @Override
    public synchronized boolean isRunning() {
        return scheduler != null;
    }
}
