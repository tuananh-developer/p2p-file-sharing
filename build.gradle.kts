plugins {
    java
    application
}

group = "com.tanh"
version = "1.0.0"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(27))
    }
}

repositories {
    mavenCentral()
}

val webrtcOsName = System.getProperty("os.name").lowercase()
val webrtcOsArch = System.getProperty("os.arch").lowercase()
val webrtcNativeClassifier = when {
    webrtcOsName.contains("linux") && webrtcOsArch in setOf("amd64", "x86_64") -> "linux-x86_64"
    webrtcOsName.contains("linux") && webrtcOsArch in setOf("aarch64", "arm64") -> "linux-aarch64"
    webrtcOsName.contains("linux") && webrtcOsArch in setOf("aarch32", "arm", "armv7l") -> "linux-aarch32"
    webrtcOsName.contains("mac") && webrtcOsArch in setOf("amd64", "x86_64") -> "macos-x86_64"
    webrtcOsName.contains("mac") && webrtcOsArch in setOf("aarch64", "arm64") -> "macos-aarch64"
    webrtcOsName.contains("windows") && webrtcOsArch in setOf("amd64", "x86_64") -> "windows-x86_64"
    webrtcOsName.contains("windows") && webrtcOsArch in setOf("aarch64", "arm64") -> "windows-aarch64"
    else -> throw GradleException(
        "No webrtc-java native artifact is published for os.name='$webrtcOsName', os.arch='$webrtcOsArch'."
    )
}

dependencies {
    implementation("com.fasterxml.jackson.core:jackson-databind:2.22.4")
    implementation("org.bouncycastle:bcpkix-jdk18on:1.86")
    implementation("dev.onvoid.webrtc:webrtc-java:1.0.2")
    implementation(
        group = "dev.onvoid.webrtc",
        name = "webrtc-java",
        version = "1.0.2",
        classifier = webrtcNativeClassifier
    )

    testImplementation("org.junit.jupiter:junit-jupiter:6.1.3")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:6.1.3")
}

application {
    mainClass.set("com.tanh.file_sharing.FileSharingApplication")
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(27)
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        showStandardStreams = true
    }
}
