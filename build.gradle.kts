import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    `java-library`
    `maven-publish`
    signing
    jacoco
    id("com.google.protobuf") version "0.10.1"
}

group = "net.kariz"
version = "0.1.0"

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

tasks.withType<JavaCompile>().configureEach {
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

signing {
    isRequired = project.hasProperty("signing.keyId")
}
