plugins {
    `java-library`
}

group = "com.github.bored-engineer"
version = "0.1.0"

repositories {
    mavenCentral()
}

val kafkaVersion = "3.9.2"

dependencies {
    // Provided by the Kafka Connect runtime; never bundle these.
    compileOnly("org.apache.kafka:connect-api:$kafkaVersion")
    compileOnly("org.apache.kafka:kafka-clients:$kafkaVersion")

    implementation(platform("com.azure:azure-sdk-bom:1.3.10"))
    implementation("com.azure:azure-storage-blob")
    implementation("com.azure:azure-identity")
    implementation("com.fasterxml.jackson.core:jackson-databind")

    testImplementation("org.apache.kafka:connect-api:$kafkaVersion")
    // An in-process Kafka broker and Connect worker for the end-to-end test.
    testImplementation("org.apache.kafka:connect-runtime:$kafkaVersion")
    testImplementation("org.apache.kafka:connect-runtime:$kafkaVersion:test")
    testImplementation("org.apache.kafka:kafka_2.13:$kafkaVersion")
    testImplementation("org.apache.kafka:kafka_2.13:$kafkaVersion:test")
    testImplementation("org.apache.kafka:kafka-clients:$kafkaVersion:test")
    testImplementation("org.apache.kafka:kafka-server-common:$kafkaVersion:test")
    testImplementation(platform("org.junit:junit-bom:5.14.5"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.slf4j:slf4j-simple:1.7.36")
}

java {
    withSourcesJar()
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(17)
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Xlint:-serial", "-Xlint:-options"))
}

tasks.test {
    useJUnitPlatform()
    // Kafka 3.9 does not run on the newest JDKs.
    javaLauncher.set(javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(17)) })
}

tasks.jar {
    manifest {
        attributes(
            "Implementation-Title" to project.name,
            "Implementation-Version" to project.version,
        )
    }
}

// Lays out a directory suitable for the Kafka Connect `plugin.path`:
//   build/connect-plugin/kafka-connect-azure-flow-logs/lib/*.jar
val connectPlugin = tasks.register<Sync>("connectPlugin") {
    group = "distribution"
    description = "Assembles a Kafka Connect plugin directory (jar + runtime dependencies)."
    into(layout.buildDirectory.dir("connect-plugin/${project.name}"))
    into("lib") {
        from(tasks.jar)
        from(configurations.runtimeClasspath)
    }
    from("README.md")
}

val connectPluginZip = tasks.register<Zip>("connectPluginZip") {
    group = "distribution"
    description = "Zips the Kafka Connect plugin directory."
    from(connectPlugin)
    into(project.name)
    archiveFileName.set("${project.name}-${project.version}.zip")
    destinationDirectory.set(layout.buildDirectory.dir("distributions"))
}

tasks.assemble {
    dependsOn(connectPluginZip)
}
