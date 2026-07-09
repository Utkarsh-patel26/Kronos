// kronos-server: HTTP API + node bootstrap. Depends on all core modules.
plugins {
    application
}

dependencies {
    implementation(project(":kronos-common"))
    implementation(project(":kronos-network"))
    implementation(project(":kronos-raft"))
    implementation(project(":kronos-storage"))
    testImplementation(libs.jqwik)
}

application {
    mainClass.set("io.kronos.server.KronosServer")
}

// Self-contained runnable fat JAR for the Docker image. We deliberately avoid an
// external shadow plugin (compatibility with Gradle 9) and instead unpack the
// runtime classpath into a single jar with a Main-Class manifest. Produces a
// stable name: build/libs/kronos-server-all.jar
tasks.register<Jar>("fatJar") {
    archiveFileName.set("kronos-server-all.jar")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE

    manifest {
        attributes["Main-Class"] = "io.kronos.server.KronosServer"
    }

    val runtimeClasspath = configurations.named("runtimeClasspath")
    dependsOn(runtimeClasspath)

    from(sourceSets.main.get().output)
    from({
        runtimeClasspath.get()
            .filter { it.name.endsWith(".jar") }
            .map { zipTree(it) }
    }) {
        // Strip signature files from any dependency jars so the fat jar stays loadable.
        exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "META-INF/MANIFEST.MF")
    }
}
