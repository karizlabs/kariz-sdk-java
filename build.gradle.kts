import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    `java-library`
    `maven-publish`
    signing
    jacoco
    id("com.google.protobuf") version "0.10.1"
}

group = "net.kariz"
version = "0.2.1"

base {
    archivesName.set("kariz-sdk")
}

description = "Official KARIZ Queue client for Java"

repositories {
    mavenCentral()
}

java {
    withSourcesJar()
    withJavadocJar()
}

tasks.named<JavaCompile>("compileJava") {
    options.release.set(8)
    options.encoding = "UTF-8"
}

tasks.named<JavaCompile>("compileTestJava") {
    options.release.set(17)
    options.encoding = "UTF-8"
}

tasks.withType<Javadoc>().configureEach {
    options.encoding = "UTF-8"
    (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:all,-missing", "-quiet")
}

sourceSets {
    main {
        proto {
            srcDir("proto")
        }
    }
}

protobuf {
    protoc {
        artifact = "com.google.protobuf:protoc:4.37.1"
    }
    plugins {
        create("grpc") {
            artifact = "io.grpc:protoc-gen-grpc-java:1.86.0"
        }
    }
    generateProtoTasks {
        all().forEach { task ->
            task.builtins.getByName("java")
            task.plugins.create("grpc")
        }
    }
}

dependencies {
    api("com.fasterxml.jackson.core:jackson-databind:2.23.1")
    api("io.grpc:grpc-protobuf:1.86.0")
    api("io.grpc:grpc-stub:1.86.0")
    api("com.google.protobuf:protobuf-java:4.37.1")
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.23.1")
    implementation("io.grpc:grpc-netty-shaded:1.86.0")

    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
    // Re-run tests when integration-test environment configuration changes.
    inputs.property("kariz.test.url", System.getenv("KARIZ_TEST_URL").orEmpty())
    inputs.property("kariz.test.key.hash", System.getenv("KARIZ_TEST_KEY").orEmpty().hashCode().toString())
    testLogging {
        events("passed", "failed", "skipped")
        exceptionFormat = TestExceptionFormat.FULL
    }
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required.set(true)
        html.required.set(true)
    }
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            artifactId = "kariz-sdk"
            from(components["java"])
            pom {
                name.set("KARIZ SDK for Java")
                description.set("Official KARIZ Queue client for Java")
                url.set("https://kariz.net")
                licenses {
                    license {
                        name.set("Apache License, Version 2.0")
                        url.set("https://www.apache.org/licenses/LICENSE-2.0")
                    }
                }
                developers {
                    developer {
                        name.set("KARIZ Labs")
                        organization.set("KARIZ")
                        organizationUrl.set("https://kariz.net")
                    }
                }
                scm {
                    url.set("https://github.com/karizlabs/kariz-sdk-java")
                    connection.set("scm:git:git://github.com/karizlabs/kariz-sdk-java.git")
                    developerConnection.set("scm:git:ssh://git@github.com/karizlabs/kariz-sdk-java.git")
                }
            }
        }
    }
}

val signingKey: Provider<String> = providers.environmentVariable("SIGNING_KEY")
    .orElse(providers.gradleProperty("signingKey"))
val signingPassword: Provider<String> = providers.environmentVariable("SIGNING_PASSWORD")
    .orElse(providers.gradleProperty("signingPassword"))

val centralPublishingRequested = provider {
    gradle.startParameter.taskNames.any { it.contains("CentralPortal", ignoreCase = true) }
}

val signingRequested = provider {
    centralPublishingRequested.get() ||
        (signingKey.isPresent && gradle.startParameter.taskNames.any {
            it.substringAfterLast(':').startsWith("sign", ignoreCase = true)
        })
}

signing {
    if (signingKey.isPresent) {
        // In-memory PGP signing via BouncyCastle: no local GnuPG installation required.
        useInMemoryPgpKeys(signingKey.get(), signingPassword.getOrElse(""))
    }
    setRequired(signingRequested)
}

// Gradle 9's signing plugin requires explicitly attaching signatures to publications.
publishing {
    publications.withType<MavenPublication>().configureEach {
        signing.sign(this)
    }
}

tasks.withType<org.gradle.plugins.signing.Sign>().configureEach {
    onlyIf { !centralPublishingRequested.get() || signingKey.isPresent }
}

val verifyMavenCentralCredentials = tasks.register("verifyMavenCentralCredentials") {
    group = "publishing"
    description = "Checks that Central Portal token and PGP signing key are configured."
    val portalUsername = providers.gradleProperty("centralPortalUsername")
        .orElse(providers.environmentVariable("CENTRAL_PORTAL_USERNAME"))
    val portalPassword = providers.gradleProperty("centralPortalPassword")
        .orElse(providers.environmentVariable("CENTRAL_PORTAL_PASSWORD"))
    doFirst {
        val missing = buildList {
            if (!portalUsername.isPresent || portalUsername.get().isBlank()) add("CENTRAL_PORTAL_USERNAME")
            if (!portalPassword.isPresent || portalPassword.get().isBlank()) add("CENTRAL_PORTAL_PASSWORD")
            if (!signingKey.isPresent) add("SIGNING_KEY (ASCII-armored private PGP key)")
        }
        if (missing.isNotEmpty()) {
            throw GradleException(
                "Missing Maven Central credentials: " + missing.joinToString(", ") +
                    "\nExport them as environment variables (or pass -PcentralPortalUsername / -PcentralPortalPassword / -PsigningKey)."
            )
        }
    }
}

tasks.matching { it.name.startsWith("nmcpPublish") && it.name.contains("CentralPortal") }.configureEach {
    dependsOn(verifyMavenCentralCredentials)
}
tasks.named("publishAggregationToCentralPortal") {
    dependsOn(verifyMavenCentralCredentials)
}
