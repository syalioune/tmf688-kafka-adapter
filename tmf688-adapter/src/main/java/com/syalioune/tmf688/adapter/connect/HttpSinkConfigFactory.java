package com.syalioune.tmf688.adapter.connect;

import java.util.Map;

/** Renders the Kafka Connect HTTP sink connector configuration for a hub. One implementation per connector flavour. */
public interface HttpSinkConfigFactory {

    Map<String, String> build(HubSpec spec);
}
