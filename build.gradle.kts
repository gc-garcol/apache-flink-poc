plugins {
    java
    application
    id("com.gradleup.shadow") version "9.6.1"
}

group = "com.example.flink"
version = "0.1.0"

val flinkVersion = "2.3.1"
val kafkaConnectorVersion = "5.1.0-2.3"
val log4jVersion = "2.24.3"

java {
    toolchain { languageVersion = JavaLanguageVersion.of(21) } // trùng với image flink:2.3.1-java21
}

repositories { mavenCentral() }

// Dependency được đóng gói vào fat-jar (connector, thư viện ngoài).
// Flink core KHÔNG nằm ở đây vì cluster đã có sẵn trong /opt/flink/lib.
val flinkShadowJar: Configuration by configurations.creating {
    exclude(group = "org.apache.flink", module = "force-shading")
    exclude(group = "com.google.code.findbugs", module = "jsr305")
    exclude(group = "org.slf4j")
    exclude(group = "org.apache.logging.log4j")
}

sourceSets {
    main {
        compileClasspath += flinkShadowJar
        runtimeClasspath += flinkShadowJar
    }
    test {
        compileClasspath += flinkShadowJar
        runtimeClasspath += flinkShadowJar
    }
}

dependencies {
    // "provided" bởi cluster: dùng để compile + chạy trong IntelliJ, không vào fat-jar
    implementation("org.apache.flink:flink-streaming-java:$flinkVersion")
    implementation("org.apache.flink:flink-clients:$flinkVersion")
    implementation("org.apache.flink:flink-connector-base:$flinkVersion") // có sẵn trong flink-dist
    implementation("org.apache.flink:flink-runtime-web:$flinkVersion") // Web UI khi chạy local
    runtimeOnly("org.apache.logging.log4j:log4j-slf4j2-impl:$log4jVersion")
    runtimeOnly("org.apache.logging.log4j:log4j-core:$log4jVersion")

    // Đóng gói vào fat-jar
    flinkShadowJar("org.apache.flink:flink-connector-kafka:$kafkaConnectorVersion")

    testImplementation(platform("org.junit:junit-bom:5.13.4"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.assertj:assertj-core:3.27.6")
}

application {
    mainClass = "com.example.flink.wordcount.WordCountJob"
    applicationDefaultJvmArgs = listOf("--add-opens=java.base/java.util=ALL-UNNAMED")
}

tasks.named<JavaExec>("run") {
    args = listOf("--bootstrap-servers", "localhost:19092", "--local-ui")
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("--add-opens=java.base/java.util=ALL-UNNAMED")
}

tasks.shadowJar {
    archiveFileName = "flink-poc-job.jar"
    configurations = listOf(flinkShadowJar)
    mergeServiceFiles()
    manifest { attributes["Main-Class"] = application.mainClass.get() }
}

tasks.register<Exec>("integrationTest") {
    group = "verification"
    description = "Build fat-jar, chạy Redpanda + Flink standalone (Docker) và kiểm tra end-to-end."
    dependsOn(tasks.shadowJar)
    commandLine("./scripts/integration-test.sh")
}
