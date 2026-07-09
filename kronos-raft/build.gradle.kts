// kronos-raft: consensus engine. Depends on common, network, and storage.
// NOTE: info.solidsoft.pitest plugin is not applied here because version 1.15.0
// uses reporting.baseDir which was removed in Gradle 9. Re-enable once a Gradle-9-
// compatible plugin version is available. The pitest junit5 runtime dep remains so
// `./gradlew pitest` works if the plugin is applied at the root level in the future.

dependencies {
    implementation(project(":kronos-common"))
    implementation(project(":kronos-network"))
    implementation(project(":kronos-storage"))
    testRuntimeOnly("org.pitest:pitest-junit5-plugin:1.2.3")
}
