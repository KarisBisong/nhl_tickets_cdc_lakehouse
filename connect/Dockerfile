# Debezium's Kafka Connect image, plus the Confluent Avro converter.
# Debezium doesn't ship the converter, which writes messages in Avro and registers their schemas
# in the Schema Registry. Built by `docker compose up` (see compose.yaml).

# Stage 1: download the converter and the libraries it needs
FROM maven:3.9-eclipse-temurin-21 AS avro
WORKDIR /build
COPY avro/pom.xml .
# Leave out libraries Kafka Connect already has: two copies of the Kafka client or the logging API
# cause hard-to-read class conflicts.
RUN mvn -q dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=/build/libs \
        -DexcludeGroupIds=org.apache.kafka,org.slf4j

# Stage 2: the Debezium image with those libraries added as a Connect plugin
FROM quay.io/debezium/connect:3.7.1.Final
COPY --from=avro /build/libs/ /kafka/connect/confluent-avro-converter/
