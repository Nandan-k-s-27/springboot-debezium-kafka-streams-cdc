# Debezium's Connect image plus Confluent's Avro converter, which Debezium no longer ships.
# The converter comes from the Schema Registry image, so the two always have the same version.
FROM confluentinc/cp-schema-registry:8.4.1 AS confluent
USER root
# The folder consists of links into other folders, so copy the files they point to. Leave out the
# other two converters and Confluent's own build of Kafka (-ccs).
RUN cp -rL /usr/share/java/kafka-serde-tools /avro-converter \
    && cd /avro-converter \
    && rm ./*-ccs.jar kafka-connect-protobuf-converter-*.jar kafka-connect-json-schema-converter-*.jar

FROM quay.io/debezium/connect:3.8.0.Final
COPY --from=confluent --chown=kafka:kafka /avro-converter /kafka/plugins/avro-converter
# The image contains 14 connectors, scans all of them at every start, and most known vulnerabilities
# are in the libraries of the others. Keep only the one we use.
RUN ln -s /kafka/connect/debezium-connector-postgres /kafka/plugins/ \
    && find /kafka/connect -mindepth 1 -maxdepth 1 ! -name debezium-connector-postgres -exec rm -r {} + \
    && rm -r /kafka/external_libs/apicurio
ENV CONNECT_PLUGIN_PATH=/kafka/plugins
