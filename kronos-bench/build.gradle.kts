plugins {
    java
    id("me.champeau.jmh") version "0.7.3"
}

// Exclude this subproject from the root allprojects/subprojects blocks that
// enforce -Werror/-Xlint:all and static-analysis plugins, since JMH annotation
// processing generates code that triggers those warnings.
configurations.all {
    resolutionStrategy.eachDependency {}
}

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
}

// Opt out of the root-level -Werror so JMH annotation-processor warnings don't
// break the bench jar build.
tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.removeAll(listOf("-Werror"))
}

repositories {
    mavenCentral()
}

dependencies {
    jmh(project(":kronos-common"))
    jmh(project(":kronos-network"))
    jmh(project(":kronos-storage"))
    jmh(project(":kronos-raft"))
    jmh(project(":kronos-server"))
    jmh(libs.junit.jupiter)
}

jmh {
    warmupIterations.set(2)
    iterations.set(3)
    fork.set(1)
    timeUnit.set("ms")
}
