package com.syalioune.tmf688.adapter.config;

import java.net.http.HttpClient;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.web.client.RestClient;

import com.syalioune.tmf688.adapter.connect.AivenHttpSinkConfigFactory;
import com.syalioune.tmf688.adapter.connect.ConfluentHttpSinkConfigFactory;
import com.syalioune.tmf688.adapter.connect.HttpSinkConfigFactory;

@Configuration(proxyBeanMethods = false)
public class AdapterConfiguration {

    /** RestClient dedicated to the Kafka Connect REST API. */
    @Bean
    RestClient kafkaConnectRestClient(RestClient.Builder builder, Tmf688Properties props) {
        var connect = props.connect();
        var httpClient = HttpClient.newBuilder()
                .connectTimeout(connect.connectTimeout())
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        var requestFactory = new JdkClientHttpRequestFactory(httpClient);
        requestFactory.setReadTimeout(connect.readTimeout());
        RestClient.Builder client = builder.clone();
        if (connect.username() != null && !connect.username().isBlank()) {
            client.defaultHeaders(h -> h.setBasicAuth(connect.username(),
                    connect.password() == null ? "" : connect.password()));
        }
        return client
                .baseUrl(connect.url().toString())
                .requestFactory(requestFactory)
                .build();
    }

    /** Created at startup, so that an API level hub can subscribe before the first notification. */
    @Bean
    NewTopic notificationTopic(Tmf688Properties props) {
        return TopicBuilder.name(props.topics().notificationTopic())
                .partitions(1)
                .replicas(props.topics().registryReplicationFactor())
                .build();
    }

    @Bean
    HttpSinkConfigFactory httpSinkConfigFactory(Tmf688Properties props) {
        return switch (props.connect().flavour()) {
            case AIVEN -> new AivenHttpSinkConfigFactory(props.connect());
            case CONFLUENT -> new ConfluentHttpSinkConfigFactory(props.connect());
        };
    }
}
