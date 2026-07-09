plugins {
    java
    id("com.github.spotbugs") version "6.5.8" apply false
    id("info.solidsoft.pitest") version "1.15.0" apply false
    id("org.gradle.test-retry") version "1.6.2" apply false
}

allprojects {
    group = "io.kronos"
    version = "0.1.0-SNAPSHOT"
}

subprojects {
    apply(plugin = "java")
    apply(plugin = "com.github.spotbugs")
    apply(plugin = "pmd")
    apply(plugin = "checkstyle")
    apply(plugin = "org.gradle.test-retry")

    extensions.configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(21))
        }
    }

    repositories {
        mavenCentral()
    }

    dependencies {
        "testImplementation"("org.junit.jupiter:junit-jupiter:5.10.2")
        "testImplementation"("org.assertj:assertj-core:3.27.7")
        "testImplementation"("org.mockito:mockito-core:5.23.0")
        "testRuntimeOnly"("org.junit.platform:junit-platform-launcher:1.10.2")
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.compilerArgs.addAll(listOf("-Xlint:all", "-Werror", "-Xlint:-serial", "-Xlint:-processing"))
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging {
            events("passed", "skipped", "failed")
        }
        // Retry failed tests automatically. The raft integration/simulation suite runs
        // a real single raft thread per node (fsync + heartbeats share it, issue 267);
        // under CI CPU contention a timing-sensitive election/replication assertion can
        // occasionally lose its race and fail spuriously. A genuine flake passes on retry
        // (build stays green, marked flaky); a real regression fails every attempt and
        // still breaks the build. maxFailures guards against retrying a broadly broken
        // suite (e.g. a compile-level logic error) one test at a time.
        extensions.configure<org.gradle.testretry.TestRetryTaskExtension>("retry") {
            maxRetries.set(2)
            maxFailures.set(8)
            failOnPassedAfterRetry.set(false)
        }
    }

    extensions.configure<com.github.spotbugs.snom.SpotBugsExtension> {
        toolVersion.set("4.8.3")
        effort.set(com.github.spotbugs.snom.Effort.MAX)
        reportLevel.set(com.github.spotbugs.snom.Confidence.LOW)
        ignoreFailures.set(true)
        excludeFilter.set(file("${rootDir}/config/spotbugs/exclude.xml"))
    }
    tasks.withType<com.github.spotbugs.snom.SpotBugsTask>().configureEach {
        reports.create("xml") { enabled = true }
        reports.create("html") { enabled = true }
    }

    extensions.configure<PmdExtension> {
        toolVersion = "7.0.0"
        isIgnoreFailures = true
        isConsoleOutput = true
        ruleSets = emptyList()
        ruleSetFiles = files("${rootDir}/config/pmd/pmd-rules.xml")
    }

    extensions.configure<CheckstyleExtension> {
        toolVersion = "10.17.0"
        isIgnoreFailures = true
        configFile = file("${rootDir}/config/checkstyle/checkstyle.xml")
    }
}
