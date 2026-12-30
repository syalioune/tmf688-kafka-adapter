# Kafka Connect worker with the Aiven HTTP sink and the TMF688 header predicate.
# Build context: repository root  ->  docker build -f deploy/connect/Dockerfile .

FROM maven:3.10.2-eclipse-temurin-27 AS smt
WORKDIR /src
COPY pom.xml .
COPY tmf688-connect-smt tmf688-connect-smt
COPY tmf688-adapter/pom.xml tmf688-adapter/pom.xml
RUN mvn -q -B -pl tmf688-connect-smt -am package -DskipTests

FROM apache/kafka:4.1.0
LABEL org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.title="tmf688-connect"
# Check the asset name on https://github.com/Aiven-Open/http-connector-for-apache-kafka/releases
# Changing the version or URL means updating AIVEN_HTTP_SHA256 too.
ARG AIVEN_HTTP_VERSION=0.9.0
ARG AIVEN_HTTP_SHA256=72fea14ea3c58a5c9d08e08c5dae2404cb5b04a8f73206c5d717d97e13fbbf07
ARG AIVEN_HTTP_URL=https://github.com/Aiven-Open/http-connector-for-apache-kafka/releases/download/v${AIVEN_HTTP_VERSION}/http-connector-for-apache-kafka-${AIVEN_HTTP_VERSION}.tar

# Prometheus JMX exporter, inactive unless KAFKA_OPTS enables it (see deploy/docker-compose.monitoring.yml).
ARG JMX_EXPORTER_VERSION=1.0.1
ARG JMX_EXPORTER_SHA256=7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1

USER root
RUN mkdir -p /opt/jmx \
 && wget -qO /opt/jmx/agent.jar "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
 && echo "${JMX_EXPORTER_SHA256}  /opt/jmx/agent.jar" | sha256sum -c -
COPY deploy/connect/jmx-exporter.yml /opt/jmx/config.yml
RUN mkdir -p /opt/connect-plugins/aiven-http /opt/connect-plugins/tmf688 \
 && wget -qO /tmp/aiven-http.tar "${AIVEN_HTTP_URL}" \
 && echo "${AIVEN_HTTP_SHA256}  /tmp/aiven-http.tar" | sha256sum -c - \
 && tar -xf /tmp/aiven-http.tar -C /opt/connect-plugins/aiven-http \
 && rm /tmp/aiven-http.tar

COPY --from=smt /src/tmf688-connect-smt/target/tmf688-connect-smt-*.jar /opt/connect-plugins/tmf688/
COPY deploy/connect/connect-distributed.properties /opt/connect/connect-distributed.properties
RUN chown -R appuser:appuser /opt/connect-plugins /opt/connect /opt/jmx

USER appuser
EXPOSE 8083
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect/connect-distributed.properties"]
