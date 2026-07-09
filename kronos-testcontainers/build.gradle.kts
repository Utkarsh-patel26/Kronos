// kronos-testcontainers: JUnit 5 / Testcontainers integration for spinning up Kronos nodes in tests.

dependencies {
    // Testcontainers core + JUnit 5 integration
    implementation("org.testcontainers:testcontainers:1.21.4")
    implementation("org.testcontainers:junit-jupiter:1.21.4")

    // Kronos HTTP client (cli module) for verifying node health
    implementation(project(":kronos-cli"))
}
