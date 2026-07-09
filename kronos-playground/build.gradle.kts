// kronos-playground: in-process 3-node demo cluster. Depends on kronos-server
// (which pulls in all core modules transitively).
plugins {
    application
}

dependencies {
    implementation(project(":kronos-server"))
    // kronos-server uses `implementation` (not `api`) for its deps, so they are
    // not visible on our compile classpath transitively. Declare what we reference
    // directly so the compiler can resolve them.
    implementation(project(":kronos-common"))
    implementation(project(":kronos-raft"))
}

application {
    mainClass.set("io.kronos.playground.Playground")
}

// Self-contained runnable fat JAR — same pattern as kronos-server:fatJar.
// Produces build/libs/kronos-playground-all.jar
tasks.register<Jar>("playgroundJar") {
    archiveFileName.set("kronos-playground-all.jar")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE

    manifest {
        attributes["Main-Class"] = "io.kronos.playground.Playground"
    }

    val runtimeClasspath = configurations.named("runtimeClasspath")
    dependsOn(runtimeClasspath)

    from(sourceSets.main.get().output)
    from({
        runtimeClasspath.get()
            .filter { it.name.endsWith(".jar") }
            .map { zipTree(it) }
    }) {
        exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "META-INF/MANIFEST.MF")
    }
}
