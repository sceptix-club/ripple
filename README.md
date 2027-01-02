# Ripple

Ripple is an offline-first messaging project for Android and Windows. Phones are designed to exchange messages directly or through other phones. A Windows peer can offer local AI through Ollama and optional web search. Ordinary messaging must work without the PC or internet.

## Mesh and desktop integration

Start with [integration progress](PROGRESS.md) for the merge history, verified builds and remaining work. The [Nearby guide](mesh/INTEGRATE_NEARBY.md) follows one message from the sender to the recipient and back. The [desktop handoff](desktopApp/PROGRESS.md) explains the Python service and the two Windows helpers.

The Android debug app simulates mesh delivery. Use the separate [F13 trial](mesh/docs/f13.md#running-the-direct-nearby-trial) for a physical Nearby probe. Phone-to-desktop AI remains disabled.

## Running the apps

Use the Android Studio run configurations or run these tasks from the repository root.

| Task | Command |
| --- | --- |
| Build the Android debug APK | `./gradlew :androidApp:assembleDebug` |
| Start the Compose desktop app | `./gradlew :desktopApp:run` |
| Start Desktop with hot reload | `./gradlew :desktopApp:hotRun --auto` |

To run local AI, follow the [Python service instructions](desktopApp/service/README.md).

## Running tests

Run the [integration checks](PROGRESS.md#verification-at-the-merge) for Mesh, the apps and the desktop service. For shared code, use the following Gradle tasks.

- Android host tests `./gradlew :shared:testAndroidHostTest`
- JVM tests `./gradlew :shared:jvmTest`

## Android playground

Select **playground** in Android Studio and run it on an emulator or phone.
Alternatively, run `./gradlew :playground:installDebug` and open **Ripple Playground**.
It installs alongside Ripple and has no release variant.

Edit [Playground()](playground/src/main/kotlin/com/example/ripple/playground/MainActivity.kt)
for local experiments. The app already depends on mesh, security, shared and testing.
Keep personal edits local so other teams can reuse the starter screen.

Select a peer, check its simulated trust status, connect and send a sample message.
Disconnect to switch peers. **Ask mock AI** works even while disconnected.
Everything runs in memory. Trust checks use a list of IDs, delivery uses a local queue
and AI replies are scripted. Use sample data only.

## Reusable test data

[Samples and fakes](testing/src/commonMain/kotlin/com/example/ripple/testing/Fakes.kt)
implement the [shared contracts](shared/src/commonMain/kotlin/com/example/ripple/shared/Services.kt).
Customize the peer list, trusted IDs or AI response function for each scenario.
Use `implementation(project(":testing"))` inside a KMP commonTest dependency block
or `debugImplementation(project(":testing"))` for Android debug builds.
Keep it out of production dependencies.

Run `./gradlew :testing:jvmTest :testing:testAndroidHostTest` to check the fakes.
