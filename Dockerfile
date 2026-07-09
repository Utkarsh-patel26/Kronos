# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# Stage 1 — build the fat JAR and a minimal custom JRE (jlink) for it.
# ---------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /app

# Copy the wrapper first so the Gradle distribution layer caches independently
# of source changes.
COPY --chmod=755 gradlew gradlew.bat settings.gradle.kts build.gradle.kts ./
COPY gradle/ gradle/
RUN chmod +x gradlew && ./gradlew --version --no-daemon

# Copy the rest of the project. .dockerignore keeps build/, .git/, .gradle/ out.
COPY . .

# Build only the server fat JAR (pulls in common, network, raft, storage).
RUN chmod +x gradlew && ./gradlew :kronos-server:fatJar --no-daemon

# Build a stripped-down runtime containing only the modules the server uses:
#   java.base      — core
#   jdk.httpserver — com.sun.net.httpserver (the HTTP API)
#   java.logging   — required transitively by com.sun.net.httpserver
#   java.net.http  — HttpClient (WebhookDelivery, clock monitor, discovery hints)
#   jdk.crypto.ec  — elliptic-curve TLS cipher suites required by HttpClient
RUN "$JAVA_HOME/bin/jlink" \
      --add-modules java.base,jdk.httpserver,java.logging,java.net.http,jdk.crypto.ec \
      --strip-debug --no-man-pages --no-header-files --compress=2 \
      --output /javaruntime

# ---------------------------------------------------------------------------
# Stage 2 — minimal runtime: bare Alpine + the custom JRE.
# ---------------------------------------------------------------------------
FROM alpine:3.21
WORKDIR /kronos

ENV JAVA_HOME=/opt/java
ENV PATH="$JAVA_HOME/bin:$PATH"

# The musl jlink runtime needs libstdc++/zlib; curl drives the compose healthcheck.
RUN apk add --no-cache libstdc++ zlib curl \
    && addgroup -S kronos && adduser -S -G kronos kronos \
    && mkdir -p /kronos/data && chown -R kronos:kronos /kronos

COPY --from=build /javaruntime "$JAVA_HOME"
COPY --from=build /app/kronos-server/build/libs/kronos-server-all.jar ./kronos-server.jar

USER kronos

# 7000 = internal Raft RPC, 8080 = client HTTP API
EXPOSE 7000 8080

ENV KRONOS_DATA_DIR=/kronos/data

ENTRYPOINT ["java", \
  "-XX:MaxRAMPercentage=75", \
  "-jar", "kronos-server.jar"]
