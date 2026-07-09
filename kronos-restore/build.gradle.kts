plugins {
    application
}

dependencies {
    implementation(project(":kronos-common"))
    implementation(project(":kronos-raft"))
    implementation(project(":kronos-storage"))
    implementation(project(":kronos-server"))
}

application {
    mainClass.set("io.kronos.restore.RestoreTool")
}

tasks.named<Jar>("jar") {
    manifest { attributes["Main-Class"] = "io.kronos.restore.RestoreTool" }
    from(configurations.runtimeClasspath.get().map { if (it.isDirectory) it else zipTree(it) })
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
}
