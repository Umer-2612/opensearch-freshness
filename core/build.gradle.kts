plugins {
    `java-library`
}

dependencies {
    api("com.fasterxml.jackson.core:jackson-databind")
    api("org.apache.kafka:kafka-clients")
    api("org.slf4j:slf4j-api")

    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testImplementation("org.opensearch:opensearch-testcontainers")
    testRuntimeOnly("org.slf4j:slf4j-simple")
}
