package com.syalioune.tmf688.adapter.it;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.kafka.KafkaContainer;

/** Containers and HTTP helpers shared by the integration tests. */
final class Stack {

    /** Module directory is the working directory of failsafe. */
    static final Path ROOT = Path.of("..").toAbsolutePath().normalize();

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private Stack() {
    }

    static KafkaContainer kafka(Network network) {
        return new KafkaContainer("apache/kafka:4.1.0").withNetwork(network).withListener("kafka:19092");
    }

    /** The real worker image of deploy/connect: HTTP sink plugin plus the predicate built from the sources. */
    // withDockerfilePath is deprecated, but withDockerfile(Path) moves the build context away from ROOT.
    @SuppressWarnings("deprecation")
    static GenericContainer<?> connect(Network network) {
        String properties;
        try {
            properties = Files.readString(ROOT.resolve("deploy/connect/connect-distributed.properties"))
                    .replace("bootstrap.servers=kafka:9092", "bootstrap.servers=kafka:19092");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        var image = new ImageFromDockerfile("tmf688-connect-it", false)
                .withFileFromPath(".", ROOT)
                .withDockerfilePath("deploy/connect/Dockerfile");
        return new GenericContainer<>(image)
                .withNetwork(network)
                .withCopyToContainer(Transferable.of(properties), "/opt/connect/connect-distributed.properties")
                .withExposedPorts(8083)
                .waitingFor(Wait.forHttp("/connector-plugins").forResponsePredicate(b -> b.contains("HttpSinkConnector"))
                        .withStartupTimeout(Duration.ofMinutes(3)));
    }

    static HttpResponse<String> send(String method, String url, String json, String bearerToken) {
        var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30))
                .method(method, json == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(json));
        if (json != null) {
            request.header("Content-Type", "application/json");
        }
        if (bearerToken != null) {
            request.header("Authorization", "Bearer " + bearerToken);
        }
        try {
            return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
