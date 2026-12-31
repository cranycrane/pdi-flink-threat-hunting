FROM flink:2.2.0-scala_2.12-java17 AS flink

# Compiles the dga_score function and the FlinkCEP job against the libraries from the Flink image
FROM eclipse-temurin:17-jdk AS build
COPY --from=flink /opt/flink/lib /flink-lib
COPY flink-java /src
COPY dga/model.json dga/suffixes.txt dga/examples.csv /classes/
RUN javac -proc:none -encoding UTF-8 -cp "/flink-lib/*" -d /classes $(find /src -name "*.java") \
 && java -cp "/classes:/flink-lib/*" cz.pdi.DgaCheck \
 && jar cf /pdi.jar -C /classes .

FROM flink
# The connector version must match the Flink version: <connector>-<flink>
ARG KAFKA_CONNECTOR=5.0.0-2.2
RUN wget -q -P /opt/flink/lib "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR}/flink-sql-connector-kafka-${KAFKA_CONNECTOR}.jar"
COPY --from=build /pdi.jar /opt/flink/lib/pdi.jar

RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
