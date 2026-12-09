plugins {
    kotlin("jvm") version "2.1.20"
    application
}

repositories { mavenCentral() }

// The SDK is small and has no dependencies: compile its sources in.
sourceSets.main { kotlin.srcDir("../../sdk/kotlin/src/main/kotlin") }

application { mainClass = "MainKt" }
