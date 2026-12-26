import java.util.zip.ZipFile

plugins {
    `java-library`
}

group = "com.github.bored-engineer"
// Releases take their version from the tag, see .github/workflows/release.yml.
version = providers.gradleProperty("releaseVersion").getOrElse("0.0.0-SNAPSHOT")

repositories {
    mavenCentral()
    // Only for testing with the schema registry converters.
    maven("https://packages.confluent.io/maven/") {
        content { includeGroup("io.confluent") }
    }
}

val kafkaVersion = "3.9.2"
val confluentVersion = "7.9.11" // the release for Kafka 3.9
val azureVersion = "1.3.10"
val junitVersion = "6.1.3"

dependencies {
    // Provided by the Kafka Connect runtime; never bundle these.
    compileOnly("org.apache.kafka:connect-api:$kafkaVersion")
    compileOnly("org.apache.kafka:kafka-clients:$kafkaVersion")

    implementation(platform("com.azure:azure-sdk-bom:$azureVersion"))
    implementation("com.azure:azure-storage-blob")
    implementation("com.azure:azure-storage-queue")
    implementation("com.azure:azure-messaging-eventgrid-namespaces")
    implementation("com.azure:azure-messaging-eventhubs")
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
    testImplementation(platform("org.junit:junit-bom:$junitVersion"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testRuntimeOnly("org.slf4j:slf4j-simple:1.7.36")
}

java {
    withSourcesJar()
}

// Tests with the converters that need a schema registry. Separate, as their dependencies would replace some
// of the versions that the connector ships with.
val converterTest = sourceSets.create("converterTest") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
    resources.srcDir("src/test/resources")
}

dependencies {
    val implementation = converterTest.implementationConfigurationName
    listOf("avro", "protobuf", "json-schema").forEach {
        implementation("io.confluent:kafka-connect-$it-converter:$confluentVersion") {
            exclude(group = "org.apache.kafka") // Confluent's own builds of it
        }
    }
    implementation("org.apache.kafka:connect-api:$kafkaVersion")
    implementation("org.apache.kafka:connect-json:$kafkaVersion")
    implementation(platform("com.azure:azure-sdk-bom:$azureVersion"))
    implementation("com.azure:azure-storage-blob")
    implementation("com.fasterxml.jackson.core:jackson-databind")
    implementation(platform("org.junit:junit-bom:$junitVersion"))
    implementation("org.junit.jupiter:junit-jupiter")
    converterTest.runtimeOnlyConfigurationName("org.junit.platform:junit-platform-launcher")
    converterTest.runtimeOnlyConfigurationName("org.slf4j:slf4j-simple:1.7.36")
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(17)
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Xlint:-serial", "-Xlint:-options"))
}

val converterTestTask = tasks.register<Test>("converterTest") {
    group = "verification"
    description = "Runs the tests with Avro, Protobuf and JSON Schema converters."
    testClassesDirs = converterTest.output.classesDirs
    classpath = converterTest.runtimeClasspath
}

tasks.check {
    dependsOn(converterTestTask)
}

tasks.withType<Test>().configureEach {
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

// Collects the license files of the bundled libraries, from their jars or else from licenses/<group>.
val bundledLicenses = tasks.register<Sync>("bundledLicenses") {
    description = "Collects the licenses of the bundled libraries."
    into(layout.buildDirectory.dir("bundled-licenses"))
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE // the same library for several platforms
    from("licenses")
    val licenseFile = Regex("(?i)META-INF/(license/)?(license|notice|al2|lgpl)[^/]*")
    val missing = mutableListOf<String>()
    configurations.runtimeClasspath.get().incoming.artifacts.artifacts.forEach { artifact ->
        val id = artifact.id.componentIdentifier as ModuleComponentIdentifier
        val inJar = ZipFile(artifact.file).use { jar ->
            jar.stream().anyMatch { !it.isDirectory && licenseFile.matches(it.name) }
        }
        if (inJar) {
            from(zipTree(artifact.file)) {
                include { it.isDirectory || licenseFile.matches(it.path) }
                includeEmptyDirs = false
                eachFile { path = "${id.group}/${id.module}/" + path.removePrefix("META-INF/") }
            }
        } else if (!file("licenses/${id.group}").isDirectory) {
            missing += id.displayName
        }
    }
    doFirst {
        check(missing.isEmpty()) { "Add the license files of $missing to licenses/<group>" }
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
    from("README.md", "LICENSE")
    from("examples") { into("examples") }
    into("licenses") {
        from(bundledLicenses)
    }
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
