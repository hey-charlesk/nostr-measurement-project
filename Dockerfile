# Build stage: Gradle wrapper + JDK 21 produce the installDist tree.
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY gradlew build.gradle.kts settings.gradle.kts ./
COPY gradle gradle
RUN ./gradlew --no-daemon --version > /dev/null
COPY src src
RUN ./gradlew --no-daemon -q installDist -x test

# Runtime: JRE only, unprivileged user, all state under /data.
FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 --create-home nostr && mkdir -p /data && chown nostr:nostr /data
WORKDIR /app
COPY --from=build /src/build/install/nostr-measure /app
ENV NOSTR_MEASURE_DB=/data/nostr-measure.db \
    NOSTR_MEASURE_RAW=/data/raw \
    NOSTR_MEASURE_HEARTBEAT=/data/monitor.heartbeat \
    JAVA_OPTS="-Xmx2g -XX:+ExitOnOutOfMemoryError"
VOLUME ["/data"]
USER nostr
ENTRYPOINT ["/app/bin/nostr-measure"]
CMD ["monitor"]
