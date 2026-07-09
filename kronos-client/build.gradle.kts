// kronos-client: Official Java Client SDK
plugins {
    java
}

dependencies {
    implementation(project(":kronos-common"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testImplementation("org.assertj:assertj-core:3.27.7")
    testImplementation("org.mockito:mockito-core:5.23.0")
}
