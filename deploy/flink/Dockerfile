FROM flink:2.2.0-scala_2.12-java17

# Verze konektoru musí odpovídat verzi Flinku: <konektor>-<flink>
ARG KAFKA_CONNECTOR=5.0.0-2.2
RUN wget -q -P /opt/flink/lib "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR}/flink-sql-connector-kafka-${KAFKA_CONNECTOR}.jar"

RUN mkdir -p /opt/flink/checkpoints && chown -R flink:flink /opt/flink/checkpoints /opt/flink/lib
