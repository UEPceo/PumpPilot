plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.compose")
}
val wsEndpoint = providers.gradleProperty("PUMPPILOT_WS_URL").orElse("wss://endpoint-not-configured.invalid/feed")
val apiEndpoint = providers.gradleProperty("PUMPPILOT_API_URL").orElse("https://api-not-configured.invalid")
android {
    namespace = "com.uepceo.pumppilot"
    compileSdk = 35
    defaultConfig {
        applicationId = "com.uepceo.pumppilot"
        minSdk = 26
        targetSdk = 35
        versionCode = 1
        versionName = "0.1.0"
        buildConfigField("String", "PUMPPILOT_WS_URL", "\""+wsEndpoint.get()+"\"")
        buildConfigField("String", "PUMPPILOT_API_URL", "\""+apiEndpoint.get()+"\"")
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }
    buildFeatures { compose = true; buildConfig = true }
    compileOptions { sourceCompatibility = JavaVersion.VERSION_17; targetCompatibility = JavaVersion.VERSION_17 }
    kotlinOptions { jvmTarget = "17" }
}
dependencies {
    implementation(platform("androidx.compose:compose-bom:2024.12.01"))
    implementation("androidx.activity:activity-compose:1.10.0")
    implementation("androidx.compose.material3:material3")
    implementation("androidx.compose.material:material-icons-extended")
    implementation("androidx.compose.ui:ui")
    implementation("androidx.compose.ui:ui-tooling-preview")
    implementation("androidx.lifecycle:lifecycle-runtime-ktx:2.8.7")
    implementation("com.squareup.okhttp3:okhttp:4.12.0")
    debugImplementation("androidx.compose.ui:ui-tooling")
    testImplementation("junit:junit:4.13.2")
    testImplementation("org.json:json:20240303")
}
