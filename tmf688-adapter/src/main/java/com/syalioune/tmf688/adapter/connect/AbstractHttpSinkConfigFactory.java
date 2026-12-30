package com.syalioune.tmf688.adapter.connect;

import java.util.LinkedHashMap;
import java.util.Map;

import com.syalioune.tmf688.adapter.config.Tmf688Properties;
import com.syalioune.tmf688.adapter.domain.EventFilter;
import com.syalioune.tmf688.adapter.domain.EventFilter.Criterion;
import com.syalioune.tmf688.adapter.domain.EventFilter.Operator;
import com.syalioune.tmf688.adapter.domain.TmfHeaders;

/**
 * Connector settings that do not depend on the HTTP sink implementation:
 * hub metadata, source topic, converters, start position, filtering SMT chain, error handling.
 */
public abstract class AbstractHttpSinkConfigFactory implements HttpSinkConfigFactory {

    protected final Tmf688Properties.Connect connect;

    protected AbstractHttpSinkConfigFactory(Tmf688Properties.Connect connect) {
        this.connect = connect;
    }

    @Override
    public final Map<String, String> build(HubSpec spec) {
        Map<String, String> c = new LinkedHashMap<>();
        c.put("name", spec.connectorName());
        c.put("tasks.max", Integer.toString(connect.tasksMax()));
        c.put("topics", spec.topic().kafkaTopic());

        // Payload forwarded verbatim: the record value already is the TMF Event JSON.
        c.put("key.converter", HubConnectorKeys.STRING_CONVERTER);
        c.put("value.converter", HubConnectorKeys.STRING_CONVERTER);
        // Headers kept as plain strings so the predicate compares exactly what the publisher wrote.
        c.put("header.converter", HubConnectorKeys.STRING_CONVERTER);

        // A new subscriber receives events published after the subscription (needs override policy on the worker).
        c.put("consumer.override.auto.offset.reset", "latest");

        // Records that fail conversion/SMTs go to a per-hub DLQ instead of stopping delivery.
        c.put("errors.tolerance", "all");
        c.put("errors.log.enable", "true");
        c.put("errors.log.include.messages", "false");
        c.put("errors.deadletterqueue.topic.name", dlqTopic(spec));
        c.put("errors.deadletterqueue.topic.replication.factor", Short.toString(connect.dlqReplicationFactor()));
        c.put("errors.deadletterqueue.context.headers.enable", "true");

        addFilterTransforms(c, spec.filter());
        // The notification topic is shared by all tenants: an API level hub only receives its own.
        if (spec.topic().id().isEmpty() && spec.tenant() != null) {
            addHeaderFilter(c, spec.filter().criteria().size(), TmfHeaders.TENANT, spec.tenant(), Operator.EQ);
        }
        addHttpSink(c, spec);

        c.putAll(connect.extraConfig());
        c.putAll(spec.extraConfig());

        // Hub metadata last so extra config can never overwrite it.
        c.put(HubConnectorKeys.HUB_ID, spec.hubId());
        c.put(HubConnectorKeys.TOPIC_ID, spec.topic().id());
        c.put(HubConnectorKeys.CALLBACK, spec.callback());
        c.put(HubConnectorKeys.QUERY, spec.query() == null ? "" : spec.query());
        c.remove(HubConnectorKeys.TYPE);
        c.remove(HubConnectorKeys.BASE_TYPE);
        c.remove(HubConnectorKeys.SCHEMA_LOCATION);
        c.putAll(spec.metadata());
        if (spec.tenant() == null) {
            c.remove(HubConnectorKeys.TENANT);
        } else {
            c.put(HubConnectorKeys.TENANT, spec.tenant());
        }
        return c;
    }

    /** Dead letter topic of a hub; the Confluent reporter topics derive their names from it. */
    protected final String dlqTopic(HubSpec spec) {
        String tenant = spec.tenant() == null ? "" : spec.tenant() + ".";
        return connect.dlqPrefix() + tenant + spec.hubId();
    }

    /** Connector class, target URL, content type, batching and retry settings. */
    protected abstract void addHttpSink(Map<String, String> config, HubSpec spec);

    /**
     * One {@code Filter} SMT per criterion, each with its own {@code HeaderValueMatches} predicate.
     * The Filter SMT drops records for which its predicate is true, so:
     * {@code field=a,b} → negate=true (drop when NOT in {a,b}); {@code field!=a,b} → negate=false.
     */
    static void addFilterTransforms(Map<String, String> c, EventFilter filter) {
        int i = 0;
        for (Criterion criterion : filter.criteria()) {
            addHeaderFilter(c, i++, criterion.field().header(),
                    String.join(",", criterion.values().stream().sorted().toList()), criterion.operator());
        }
    }

    private static void addHeaderFilter(Map<String, String> c, int i, String header, String values,
                                        Operator operator) {
        String t = "tmf688f" + i;
        String p = "tmf688p" + i;
        c.merge("transforms", t, (all, one) -> all + "," + one);
        c.merge("predicates", p, (all, one) -> all + "," + one);

        c.put("transforms." + t + ".type", HubConnectorKeys.FILTER_SMT_CLASS);
        c.put("transforms." + t + ".predicate", p);
        c.put("transforms." + t + ".negate", Boolean.toString(operator == Operator.EQ));

        c.put("predicates." + p + ".type", HubConnectorKeys.HEADER_PREDICATE_CLASS);
        c.put("predicates." + p + ".header.name", header);
        c.put("predicates." + p + ".values", values);
    }
}
