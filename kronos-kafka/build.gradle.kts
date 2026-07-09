// kronos-kafka: Kafka Connect Connector for Kronos export CDC stream
plugins {
    java
}

dependencies {
    implementation("org.apache.kafka:connect-api:3.7.0")
    implementation("org.json:json:20240303")
}
