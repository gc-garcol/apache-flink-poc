plugins {
    java
    application
    id("com.gradleup.shadow") version "9.6.1"
}

group = "com.example.flink"
version = "0.1.0"

// Flink 2.2: bản mới nhất Flink CDC 3.7 Pipeline hỗ trợ chính thức (1.20 / 2.2).
val flinkVersion = "2.2.2"
val kafkaConnectorVersion = "5.1.0-2.2"
val log4jVersion = "2.24.3"
val flinkCdcVersion = "3.7.0-2.2"

java {
    toolchain { languageVersion = JavaLanguageVersion.of(21) } // trùng với image flink:2.2.2-java21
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
    // Pipeline connector cho Flink CDC (sink Oracle + patch Debezium), build thành jar riêng
    // (cdcConnectorJar), đặt vào lib/ của Flink CDC. Không liên quan tới fat-jar của job word count.
    create("cdc")
}

// Được đóng gói vào jar connector: source Oracle của Flink CDC (đã kèm Debezium + ojdbc8).
val cdcBundle: Configuration by configurations.creating {
    isTransitive = false
}
configurations["cdcCompileOnly"].extendsFrom(cdcBundle)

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

    // Flink CDC pipeline connector (source set "cdc"): Flink + flink-cdc-common do runtime cung cấp
    "cdcCompileOnly"("org.apache.flink:flink-cdc-common:$flinkCdcVersion")
    "cdcCompileOnly"("org.apache.flink:flink-streaming-java:$flinkVersion")
    "cdcCompileOnly"("org.slf4j:slf4j-api:2.0.17")
    cdcBundle("org.apache.flink:flink-cdc-pipeline-connector-oracle:$flinkCdcVersion")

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
    // Shadow 9 mặc định EXCLUDE file trùng tên trước khi transformer chạy -> META-INF/services của
    // các connector (kafka, oracle-cdc, jdbc) không được merge. INCLUDE để mergeServiceFiles() gộp.
    duplicatesStrategy = DuplicatesStrategy.INCLUDE
    mergeServiceFiles()
    manifest { attributes["Main-Class"] = application.mainClass.get() }
}

// Jar connector cho Flink CDC: source Oracle (flink-cdc-pipeline-connector-oracle) + sink Oracle tự viết
// + patch Debezium. Mount vào /opt/flink-cdc/lib/connectors trong container Flink.
val cdcConnectorJar by tasks.registering(com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar::class) {
    group = "build"
    description = "Build jar pipeline connector Oracle (source + sink) cho Flink CDC."
    archiveFileName = "flink-cdc-pipeline-connector-oracle-sync.jar"
    destinationDirectory = layout.buildDirectory.dir("cdc-lib")
    from(sourceSets["cdc"].output) // vào trước: bản patch Debezium thắng bản gốc
    configurations = listOf(cdcBundle)
    duplicatesStrategy = DuplicatesStrategy.INCLUDE
    mergeServiceFiles() // gộp META-INF/services/...Factory của source (oracle) và sink (oracle-jdbc)
    // Class Debezium được patch trong src/cdc/java/io/debezium: giữ bản đầu tiên (bản patch).
    filesMatching("io/debezium/**") { duplicatesStrategy = DuplicatesStrategy.EXCLUDE }
}
tasks.assemble { dependsOn(cdcConnectorJar) }

tasks.register<Exec>("integrationTest") {
    group = "verification"
    description = "Build fat-jar, chạy Redpanda + Flink standalone (Docker) và kiểm tra end-to-end."
    dependsOn(tasks.shadowJar)
    commandLine("./scripts/integration-test.sh")
}
