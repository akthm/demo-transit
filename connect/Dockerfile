# debezium/connect ships Debezium's SOURCE connectors (Postgres, MySQL, etc.)
# but NOT a JDBC sink connector -- we add Confluent's kafka-connect-jdbc for
# that half of the pipeline (source -> Redpanda -> sink -> mirror DB).
FROM debezium/connect:3.0.0.Final

ARG POSTGRES_JDBC_VERSION=42.7.3
ARG KAFKA_CONNECT_JDBC_VERSION=10.7.4

USER root

# PostgreSQL JDBC driver, needed by both the source connector's runtime deps
# and the sink connector to talk to postgres-mirror.
RUN cd /kafka/libs && \
    curl -sSLO https://jdbc.postgresql.org/download/postgresql-${POSTGRES_JDBC_VERSION}.jar

# Confluent JDBC sink connector plugin.
RUN mkdir -p "$KAFKA_CONNECT_PLUGINS_DIR/kafka-connect-jdbc" && \
    cd "$KAFKA_CONNECT_PLUGINS_DIR/kafka-connect-jdbc" && \
    curl -sSLO https://packages.confluent.io/maven/io/confluent/kafka-connect-jdbc/${KAFKA_CONNECT_JDBC_VERSION}/kafka-connect-jdbc-${KAFKA_CONNECT_JDBC_VERSION}.jar && \
    curl -sSLO https://jdbc.postgresql.org/download/postgresql-${POSTGRES_JDBC_VERSION}.jar

USER kafka
