plugins {
    id("com.android.application")
    id("org.jetbrains.kotlin.android")
    id("org.jetbrains.kotlin.plugin.compose")
}
val wsEndpoint = providers.gradleProperty("PUMPPILOT_WS_URL").orElse("wss://endpoint-not-configured.invalid/feed")
val apiEndpoint = providers.gradleProperty("PUMPPILOT_API_URL").orElse("https://api-not-configured.invalid")
val mwdatApplicationId = providers.gradleProperty("mwdat_application_id").orElse("0")
val mwdatClientToken = providers.gradleProperty("mwdat_client_token").orElse("0")

// Permanent signing for the parallel app. The keystore and its passwords
// live only in GitHub Actions secrets; CI decodes the keystore into the
// runner temp directory and passes its path/passwords through these
// environment variables. Nothing signing-related is ever committed.
// See docs/ANDROID_PARALLEL_APP.md.
val parallelKeystoreFile = providers.environmentVariable("PUMPPILOT_PARALLEL_KEYSTORE_FILE")
val parallelKeystorePassword = providers.environmentVariable("PUMPPILOT_PARALLEL_KEYSTORE_PASSWORD")
val parallelKeyAlias = providers.environmentVariable("PUMPPILOT_PARALLEL_KEY_ALIAS")
val parallelKeyPassword = providers.environmentVariable("PUMPPILOT_PARALLEL_KEY_PASSWORD")
val parallelSigningConfigured = listOf(
    parallelKeystoreFile, parallelKeystorePassword, parallelKeyAlias, parallelKeyPassword,
).all { it.isPresent && it.get().isNotBlank() } &&
    file(parallelKeystoreFile.get()).isFile

android {
    namespace = "com.uepceo.pumppilot"
    compileSdk = 37
    defaultConfig {
        applicationId = "com.uepceo.pumppilot"
        minSdk = 31
        targetSdk = 36
        versionCode = 3
        versionName = "0.2.0"
        buildConfigField("String", "PUMPPILOT_WS_URL", "\""+wsEndpoint.get()+"\"")
        buildConfigField("String", "PUMPPILOT_API_URL", "\""+apiEndpoint.get()+"\"")
        manifestPlaceholders["mwdat_application_id"] = mwdatApplicationId.get()
        manifestPlaceholders["mwdat_client_token"] = mwdatClientToken.get()
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }
    signingConfigs {
        if (parallelSigningConfigured) {
            create("parallel") {
                storeFile = file(parallelKeystoreFile.get())
                storePassword = parallelKeystorePassword.get()
                keyAlias = parallelKeyAlias.get()
                keyPassword = parallelKeyPassword.get()
                enableV1Signing = true
                enableV2Signing = true
            }
        }
    }
    buildTypes {
        debug {
            resValue("string", "app_name", "PumpPilot")
        }
        release {
            resValue("string", "app_name", "PumpPilot")
        }
        // Side-by-side install next to the standard app: distinct
        // applicationId, so installing/updating it never touches the
        // already-installed app or its data. A build type (not a flavor)
        // keeps the existing debug/test task names and CI unchanged.
        // Permanently signed when the PUMPPILOT_PARALLEL_* environment
        // variables are present (CI secrets); unsigned otherwise, never
        // ephemeral-signed.
        create("parallel") {
            initWith(getByName("release"))
            applicationIdSuffix = ".parallel"
            versionNameSuffix = "-parallel"
            resValue("string", "app_name", "PumpPilot Parallel")
            matchingFallbacks += listOf("release")
            if (parallelSigningConfigured) {
                signingConfig = signingConfigs.getByName("parallel")
            }
        }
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
    implementation("com.meta.wearable:mwdat-core:1.2.0")
    implementation("com.meta.wearable:mwdat-speech:1.2.0")
    debugImplementation("androidx.compose.ui:ui-tooling")
    testImplementation("junit:junit:4.13.2")
    testImplementation("org.json:json:20240303")
}
