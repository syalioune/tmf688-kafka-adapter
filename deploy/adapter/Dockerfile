# Build context: repository root  ->  docker build -f deploy/adapter/Dockerfile .
FROM maven:3.10.2-eclipse-temurin-27 AS build
WORKDIR /src
COPY pom.xml .
COPY tmf688-connect-smt/pom.xml tmf688-connect-smt/pom.xml
COPY tmf688-adapter tmf688-adapter
RUN mvn -q -B -pl tmf688-adapter -am package -Dmaven.test.skip=true

FROM eclipse-temurin:25-jre
LABEL org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.title="tmf688-adapter"
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY --from=build /src/tmf688-adapter/target/tmf688-adapter-*.jar app.jar
USER app
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
