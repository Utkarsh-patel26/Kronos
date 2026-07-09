// kronos-storage: WAL + snapshot I/O. Depends only on common.
// NOTE: info.solidsoft.pitest plugin is not applied here because version 1.15.0
// uses reporting.baseDir which was removed in Gradle 9. Re-enable once a Gradle-9-
// compatible plugin version is available.

dependencies {
    implementation(project(":kronos-common"))
    testImplementation(libs.jqwik)
    testRuntimeOnly("org.pitest:pitest-junit5-plugin:1.2.3")
}