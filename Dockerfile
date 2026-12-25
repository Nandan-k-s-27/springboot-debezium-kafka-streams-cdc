# Build the JAR first: ./gradlew bootJar
FROM eclipse-temurin:25-jre-noble AS layers
WORKDIR /build
COPY build/libs/order-cdc.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --launcher --destination extracted

# Not Alpine: RocksDB, the state store, needs glibc
FROM eclipse-temurin:25-jre-noble
# The base image lags behind Ubuntu's fixes. These two packages have CVE-2026-150246 in it.
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade login passwd \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10001 --no-create-home app \
    && install -d -o app /var/lib/order-cdc
WORKDIR /app
# Rarely changing layers first, so that a code change rebuilds only the last one
COPY --from=layers /build/extracted/dependencies/ ./
COPY --from=layers /build/extracted/spring-boot-loader/ ./
COPY --from=layers /build/extracted/snapshot-dependencies/ ./
COPY --from=layers /build/extracted/application/ ./
USER app
ENV STATE_DIR=/var/lib/order-cdc
VOLUME /var/lib/order-cdc
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --start-period=60s --retries=6 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/localhost/8080 && printf 'GET /actuator/health/readiness HTTP/1.0\\r\\n\\r\\n' >&3 && head -1 <&3 | grep -q ' 200'"]
# RocksDB lives outside the heap, so the heap gets less than half of the container
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=40", "-XX:+ExitOnOutOfMemoryError", \
    "--enable-native-access=ALL-UNNAMED", "org.springframework.boot.loader.launch.JarLauncher"]
