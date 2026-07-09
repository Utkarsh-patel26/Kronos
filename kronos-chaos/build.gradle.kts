// kronos-chaos: fault-tolerance / chaos tests that exercise a live 3-node cluster
// over HTTP. These tests do NOT run as part of the normal `test` task — they need
// a running cluster (KRONOS_NODE{1,2,3}_URL env vars) and are driven by a dedicated
// `chaosTest` task, invoked from CI after `docker compose up`.
dependencies {
    testImplementation(project(":kronos-common"))
}

// A separate source set keeps chaos tests out of the default `test` task.
sourceSets {
    create("chaos") {
        compileClasspath += sourceSets.main.get().output
        runtimeClasspath += sourceSets.main.get().output
    }
}

val chaosImplementation: Configuration by configurations.getting {
    extendsFrom(configurations.testImplementation.get())
}
configurations["chaosRuntimeOnly"].extendsFrom(configurations.testRuntimeOnly.get())

dependencies {
    chaosImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    chaosImplementation("org.assertj:assertj-core:3.27.7")
    "chaosRuntimeOnly"("org.junit.platform:junit-platform-launcher:1.10.2")
}

val chaosTest = tasks.register<Test>("chaosTest") {
    description = "Runs chaos / fault-tolerance tests against a live cluster."
    group = "verification"
    testClassesDirs = sourceSets["chaos"].output.classesDirs
    classpath = sourceSets["chaos"].runtimeClasspath
    useJUnitPlatform()
    // Surface the cluster URLs to the tests; defaults match docker-compose port mapping.
    systemProperty("kronos.node1.url", System.getenv().getOrDefault("KRONOS_NODE1_URL", "http://localhost:8081"))
    systemProperty("kronos.node2.url", System.getenv().getOrDefault("KRONOS_NODE2_URL", "http://localhost:8082"))
    systemProperty("kronos.node3.url", System.getenv().getOrDefault("KRONOS_NODE3_URL", "http://localhost:8083"))
    testLogging { events("passed", "skipped", "failed") }
}
