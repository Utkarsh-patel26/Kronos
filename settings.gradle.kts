rootProject.name = "kronos"

include(
    "kronos-common",
    "kronos-network",
    "kronos-raft",
    "kronos-storage",
    "kronos-server",
    "kronos-gui",
    "kronos-cli",
    "kronos-chaos",
    "kronos-bench",
    "kronos-fuzz",
    "kronos-testcontainers",
    "kronos-playground",
    "kronos-restore",
    "kronos-client",
    "kronos-kafka"
)

// Gradle auto-loads gradle/libs.versions.toml as the "libs" catalog.
