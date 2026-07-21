# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Kafka Manager — a JavaFX desktop GUI for managing/monitoring Apache Kafka clusters. Uses the official Kafka Java client (no librdkafka/OpenSSL dependency). Requires **JDK 17+** and **Maven 3.6+**. UI text and inline comments are in Chinese; keep that convention when editing.

## Common commands

`build.sh` and `run.sh` at the repo root hard-code `JAVA_HOME=/opt/homebrew/opt/openjdk@17` and `$HOME/maven/bin` — adjust those if your toolchain lives elsewhere.

```bash
mvn compile                 # compile
mvn javafx:run              # run the app (use this, not `java -jar`, unless you set up the JavaFX module path)
mvn clean package -DskipTests   # shaded JAR at target/kafka-manager-1.0.0.jar
./run.sh                    # convenience wrapper for javafx:run
./build.sh                  # convenience wrapper for package
```

There is no test suite and no lint config; `mvn test` is a no-op.

To run the shaded JAR standalone you must supply the JavaFX modules:
`java --module-path $PATH_TO_FX --add-modules javafx.controls,javafx.fxml -jar target/kafka-manager-1.0.0.jar`

### Native installers

`pom.xml` uses `org.panteleyev:jpackage-maven-plugin`. JavaFX platform-specific modular JARs are copied to `target/javafx-modules` during `prepare-package` and passed to `jlink` via `--module-path` / `--add-modules`, so the runtime image includes the correct native libraries for each platform.

```bash
# macOS Apple Silicon (DMG)
mvn -Pmac-package clean package jpackage:jpackage

# macOS Intel x64 (DMG)
mvn -Pmac-x64-package clean package jpackage:jpackage

# Windows (EXE installer; run on a Windows machine with JDK 17+)
mvn -Pwindows-package clean package jpackage:jpackage
```

Outputs land in `target/dist/` (e.g. `Kafka Manager-1.0.0.dmg`). Icons: `packaging/app-icon.icns` and `packaging/app-icon.ico`.

## Architecture

Classic FXML/MVC JavaFX layout under `com.kafka.manager`:

- `MainApp` → loads `ui/MainLayout` → `fxml/MainLayout.fxml` with `MainLayoutController` as the shell.
- Shell hosts a cluster ComboBox in the toolbar and a nav sidebar (Dashboard / Topics / ConsumerGroups / Messages / Monitoring / Settings). Selecting a nav item calls `MainLayoutController.loadPage(fxml)` which swaps the center of a `BorderPane`.
- **Cluster propagation:** `MainLayoutController` owns the currently `activeCluster`. Every page controller that needs it implements `controller.ClusterAware`; `loadPage()` calls `setCluster(activeCluster)` right after `FXMLLoader.load()`. When the user picks a different cluster from the ComboBox, `loadPage(currentPage)` is called again to re-inject the new cluster into the current page — pages must re-fetch data inside `setCluster`, not `initialize`.
- **Persistence:** `util.ClusterStorage` reads/writes the cluster list to `~/.kafka-manager/clusters.json` via Jackson. `MainLayoutController` calls `saveAll` after every add/edit/delete.
- **Kafka access:** all cluster I/O goes through `service.KafkaService`. Each public method opens a fresh `AdminClient`/`KafkaConsumer`/`KafkaProducer` inside a try-with-resources — there is no shared/pooled client, so controllers should push these calls onto a background thread (they are blocking with a 15 s timeout) and marshal results back with `Platform.runLater`.
- **SASL:** `KafkaService.getLoginModule()` maps `PLAIN` → `PlainLoginModule`, `SCRAM-SHA-256/512` → `ScramLoginModule`. Only `PLAINTEXT` and `SASL_PLAINTEXT` are wired end-to-end in the props builders; SSL/SASL_SSL branches are not implemented yet — extend `buildProducerProps` / `buildConsumerProps` / `createAdminClient` together when adding them.
- **Bootstrap servers:** `Cluster.getBootstrapServers()` accepts a comma-separated `bootstrapHost` and appends `bootstrapPort` to hosts that don't already carry `host:port`. Preserve this shape in the UI/model.
- **Consumer group IDs:** `consumeMessages()` uses a throwaway `kafka-manager-<UUID>` group with `enable.auto.commit=false` — do not change this unless you also handle offset cleanup.

FXML lives under `src/main/resources/com/kafka/manager/fxml/` and is loaded by classpath path (`/com/kafka/manager/fxml/<Name>.fxml`); the single stylesheet is `resources/com/kafka/manager/css/style.css`, loaded once in `MainApp.start()`.

## Adding a new page

1. Create `fxml/<Name>.fxml` with `fx:controller="com.kafka.manager.controller.<Name>Controller"`; its root must be a `BorderPane` (that's what `loadPage` casts to).
2. Create `controller/<Name>Controller`. If it needs the current cluster, implement `ClusterAware` and do data loading in `setCluster`, not `initialize`.
3. Add a nav button in `MainLayout.fxml` and a matching `onNav<Name>` handler + `show<Name>()` in `MainLayoutController` (register the button in `navButtons` inside `initialize`).

## Known gaps (per README / SUMMARY)

- SSL / SASL_SSL not tested; SCRAM login module wired but no cluster-dialog UI for it.
- Monitoring page has no JMX/Jolokia backing yet.
- Settings persistence is not implemented.
