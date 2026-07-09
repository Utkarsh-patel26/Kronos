plugins {
    java
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

dependencies {
    implementation(project(":kronos-common"))
    implementation(project(":kronos-network"))
    implementation(project(":kronos-raft"))
    implementation(project(":kronos-storage"))
    implementation(project(":kronos-server"))

    // Jazzer JUnit 5 integration — in unit-test mode (@FuzzTest) runs one deterministic
    // iteration; pass --fuzz for coverage-guided fuzzing.
    testImplementation("com.code-intelligence:jazzer-junit:0.22.1")
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

// The root build applies -Werror to every subproject.  Jazzer's annotation
// processor and its generated stubs can emit warnings that would break the
// build under -Werror.  Drop that flag for this subproject only; all other
// lint checks are kept so the harnesses still compile cleanly.
tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.remove("-Werror")
    // Jazzer-junit pulls in some deprecated API; suppress to keep output clean.
    options.compilerArgs.add("-Xlint:-deprecation")
}

tasks.test {
    useJUnitPlatform()
    // In unit-test (non-fuzzing) mode Jazzer runs each @FuzzTest for exactly one
    // iteration using a fixed seed, which is fast and safe for CI.
    // Bytecode-level coverage hooks are disabled here so the test run is a plain
    // JUnit execution without the Jazzer agent on the classpath.
    jvmArgs("-Djazzer.hooks=false")
    testLogging {
        events("passed", "skipped", "failed")
    }
}
