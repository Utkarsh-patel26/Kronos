// kronos-testcontainers: JUnit 5 / Testcontainers integration for spinning up Kronos nodes in tests.

dependencies {
    // Testcontainers core + JUnit 5 integration
    implementation("org.testcontainers:testcontainers:2.0.5")
    implementation("org.testcontainers:junit-jupiter:2.0.5")

    // Kronos HTTP client (cli module) for verifying node health
    implementation(project(":kronos-cli"))
}
