# Copilot instructions: MarkLogic Spark Connector

Actionable guidance verified against this repository (version `3.2-SNAPSHOT` in `gradle.properties`).
`PROJECT_ANALYSIS.md` at the repo root holds the long-form analysis and per-file inventory. When docs and
code disagree, the code is authoritative (see "Known issues").

## Project at a glance

- Apache Spark DataSource V2 connector for Progress MarkLogic. Format short name `marklogic`, registered in
  `marklogic-spark-connector/src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`
  → `com.marklogic.spark.DefaultSource`.
- Java 17 toolchain (source/target 17), Spark 4.2.0 / Scala 2.13 (`spark-sql_2.13`, `compileOnly`),
  MarkLogic Java Client 8.1.0, Gradle wrapper 8.14.3.
- Supported runtime (`docs/index.md`): Spark 4.0+, Java 17+, MarkLogic 9.0-9+ for writes, 10.0-9+ for reads.
  Spark 3 users stay on connector 2.x.
- MarkLogic Flux embeds this connector. Option keys, the messages bundle and `com.marklogic.spark.api` are a
  contract with Flux and end users.

## Repository layout

| Path | Purpose |
|---|---|
| `marklogic-spark-connector/` | The only published module. Code in `src/main/java/com/marklogic/spark/**` and `com/marklogic/langchain4j/**`. |
| `marklogic-spark-connector/src/main/resources/marklogic-spark-messages.properties` | Option display names used in error messages; Flux overrides them. |
| `marklogic-spark-connector/src/test/{java,resources,python}` | JUnit 5 tests (mostly integration), fixtures, `python/test_program.py`. |
| `test-app/` | ml-gradle 6.2.0 app (`spark-test`) deployed to MarkLogic for tests: `src/main/ml-config`, `ml-data`, `ml-modules`, `ml-schemas`, `ml-schemas-12`. |
| `docs/` | Jekyll (just-the-docs) user docs. Option tables are in `docs/configuration.md` and `docs/writing.md`; reading docs in `docs/reading-data/`. |
| `examples/` | Standalone Gradle builds (`getting-started`, `java-dependency`, `entity-aggregation`), not in `settings.gradle`. |
| `Jenkinsfile`, `docker-compose.yaml` | CI (Jenkins only, no GitHub Actions) and local MarkLogic + Caddy proxy. |

## Build and test

Use `./gradlew` with **JDK 17** (`JAVA_HOME` pointing at a JDK 17). The Jenkins toolchain paths in
`gradle.properties` print harmless "does not exist" warnings locally.

- Compile. Warnings fail the build (`-Xlint:unchecked -Xlint:deprecation -Werror`):
  `./gradlew :marklogic-spark-connector:compileJava :marklogic-spark-connector:compileTestJava`
- Tests that need **no MarkLogic** (quick check, about 30s):

  ```sh
  ./gradlew :marklogic-spark-connector:test \
    --tests 'com.marklogic.langchain4j.MakeEmbeddingModelTest' \
    --tests 'com.marklogic.spark.BuildConnectionPropertiesTest' \
    --tests 'com.marklogic.spark.GetSparkSessionTest' \
    --tests 'com.marklogic.spark.RedactionUtilTest' \
    --tests 'com.marklogic.spark.core.DOMChunkSelectorTest' \
    --tests 'com.marklogic.spark.core.DocumentPipelineFactoryTest' \
    --tests 'com.marklogic.spark.core.classifier.ConfigHelperTest' \
    --tests 'com.marklogic.spark.core.classifier.TokenRefreshHandlerTest' \
    --tests 'com.marklogic.spark.dom.DOMHelperTest' \
    --tests 'com.marklogic.spark.reader.document.MakeForestPartitionsTest' \
    --tests 'com.marklogic.spark.reader.file.ConvertMlcpMetadataTest' \
    --tests 'com.marklogic.spark.reader.file.MakeFilePartitionsTest' \
    --tests 'com.marklogic.spark.reader.filter.FilterFactoryTest' \
    --tests 'com.marklogic.spark.reader.optic.CalculatePartitionsTest' \
    --tests 'com.marklogic.spark.reader.optic.MergeBucketsTest' \
    --tests 'com.marklogic.spark.reader.optic.PlanUtilTest' \
    --tests 'com.marklogic.spark.writer.BuildIncrementalWriteFilterTest' \
    --tests 'com.marklogic.spark.writer.WriteContextTest' \
    --tests 'com.marklogic.spark.writer.file.FileUtilTest' \
    --tests 'com.marklogic.spark.writer.file.MetadataEntryNameTest' \
    --tests 'com.marklogic.spark.writer.file.ZipFileWriterListenerTest'
  ```

- Full suite (needs MarkLogic; see `CONTRIBUTING.md`):
  1. `docker compose up -d --build`. Image and log volume come from `.env`. Caddy maps 8115→8015 and 8116→8016.
  2. Put `mlPassword=...` in `gradle-local.properties` (gitignored, never commit it).
  3. `./gradlew -i mlDeploy`. On MarkLogic 12 this also deploys `test-app/src/main/ml-schemas-12`.
  4. `./gradlew test`. `TestConfig` connects to port **8116** by default; override it with env var `ML_REST_PORT`.
- `test` is `finalizedBy jacocoTestReport`. The report is at
  `marklogic-spark-connector/build/reports/jacoco/test/html/index.html`. No coverage threshold is enforced.
- Uber JAR for PySpark/spark-submit: `./gradlew clean shadowJar` →
  `marklogic-spark-connector/build/libs/marklogic-spark-connector-<version>.jar`. It has no package relocation
  and is not published.
- The test JVM needs `--add-exports=java.base/{sun.nio.ch,sun.util.calendar,sun.security.action}=ALL-UNNAMED`
  and `-Xmx6g`. Gradle sets these; IDE run configurations must set them too.
- `./gradlew :test-app:reloadTestData` wipes `spark-test-test-content` and reloads it.
- CI (`Jenkinsfile`, JDK 17.0.2) runs `mlDeploy`, then `mlLoadData` a second time to avoid duplicate Optic
  rows, then `./gradlew clean test jacocoTestReport || true`. **CI does not fail on test failures**, so check
  the JUnit results.

## Architecture (where changes go)

`DefaultSource` picks the table from the options, checking in this order:

1. `path`/`paths` → `MarkLogicFileTable` (`reader/file`, `writer/file`: ZIP/gzip/archive/MLCP/RDF/JSON Lines/aggregate XML).
2. Key present for any of `read.documents.{query,stringQuery,collections,directory,options,uris}` → `DocumentTable` + `DocumentRowSchema`.
3. Triples options (nonblank) → `DocumentTable` + `reader/file/TripleRowSchema`.
4. `spark.marklogic.read.opticQuery` → `MarkLogicTable` (Optic reader, `reader/optic`, with filter/limit/aggregate/sort push-down).
5. Custom-code read options → `MarkLogicTable` (`reader/customcode`).
6. Otherwise a write → `MarkLogicTable(new WriteContext(...))`.

- `MarkLogicTable` supports BATCH_READ, MICRO_BATCH_READ, BATCH_WRITE and STREAMING_WRITE. `DocumentTable` is read-only.
- Writes: `MarkLogicWrite` → `WriteBatcherDataWriter` (DMSDK `WriteBatcher`). Rows become documents through
  `RowConverter` implementations (`ArbitraryRowConverter`, `DocumentRowConverter`, `FileRowConverter`,
  `writer/rdf/RdfRowConverter`). Custom-code writes live in `writer/customcode`.
- Enrichment (`core/`): `DocumentPipeline` runs text extraction (Tika), then splitting, then classification
  (Semaphore), then embeddings (langchain4j). The Nuclia (NUA) path is an alternative pipeline.
  `DocumentPipelineFactory` builds it from options.
- Driver/executor split: contexts (`Context` → `ContextSupport` → `WriteContext`, `OpticReadContext`, …), partitions
  and factories are `Serializable` and travel to executors. Create `DatabaseClient`s, Tika parsers and HTTP clients
  on executors (`connectToMarkLogic()`), never in serialized fields.
- Public extension API: `com.marklogic.spark.api.WriteListener` and `FileWriteListener` (`@since 3.2.0`).

## Coding conventions

- Every Java file starts with:
  ```java
  /*
   * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
   */
  ```
  The start year is always 2023 (`.copyrightconfig`). Use the current year as the end year in new files.
- `.editorconfig`: 4-space indent for Java, 2 elsewhere, LF, UTF-8, final newline. Java 17 features
  (pattern-matching `instanceof`, text blocks, records) are in use. Keep code free of unchecked/deprecation warnings.
- **Options**: every key is a `public static final String` in `Options.java`, using the form
  `spark.marklogic.<read|write|client|...>.<name>` (prefix constants end with `.`). Give each new option a Javadoc
  with `@since X.Y.Z`. Mark unstable options with `@Experimental`. Read options only through `Context` getters
  (`hasOption` = nonblank, `getStringOption` trims, `getIntOption`/`getNumericOption(name, default, min)`,
  `getBooleanOption`). Don't parse raw property maps.
- **Errors**: throw `ConnectorException` (unchecked) with a user-facing message. Refer to options in messages through
  `context.getOptionNameForMessage(option)`. This looks the key up in `marklogic-spark-messages.properties`. A
  missing key throws `MissingResourceException` instead of the intended error (verified), so **add a key for every
  option that can appear in an error** (an empty value is fine).
- **Logging**: use `Util.MAIN_LOGGER` (logger `com.marklogic.spark`) for user-relevant info/warn. Use class-level
  SLF4J loggers for debug/trace. Never log option values that may hold credentials.
- Add `serialVersionUID` to new serializable classes, as existing contexts and partitions do.

## Adding or changing an option: checklist

1. Add the constant and Javadoc (`@since`) in `Options.java`.
2. Read it through `Context` in the right context class, validating ranges with the `min` argument.
3. Add a display-name key in `marklogic-spark-messages.properties` if it can appear in an error.
4. If it can hold a secret, make sure its key matches `RedactionUtil`'s hints
   (`password|apikey|secret|token|connectionstring`) or document the needed `spark.redaction.regex`.
5. Add tests, both happy path and invalid value (`assertThrowsConnectorException`).
6. Add a row to the right table in `docs/configuration.md`, `docs/writing.md` or `docs/reading-data/*.md`.

## Testing requirements

- Mirror the main package in `src/test/java`. Integration tests extend `AbstractIntegrationTest` or a more specific
  base class (`writer/AbstractWriteTest`, `writer/rdf/AbstractWriteRdfTest`, `writer/embedding/AbstractEmbeddingTest`,
  `reader/optic/AbstractPushDownTest`).
- Use the base helpers:
  - `newSparkSession()`: `local[*]`, UTC.
  - `newDefaultReader()`: Optic `op.fromView('Medical','Authors')`, 15 rows.
  - `newWriter()`/`defaultWrite()`/`makeClientUri()`.
  - `assertThrowsConnectorException(...)`: unwraps `SparkException` and asserts that sensitive values are redacted.
  - `@TempDir` for file output.
  - `SerializeUtil` to prove new contexts/partitions serialize.
- Tests run as `spark-test-user`. Write permissions are `spark-user-role,read,spark-user-role,update`. **Before** each test,
  every document **not** in the `test-config` collection is deleted. Put shared fixtures in
  `test-app/src/main/ml-data` (collection `test-config`) and TDEs in `test-app/src/main/ml-schemas/tde`. TDEs that
  only work on MarkLogic 12 go in `ml-schemas-12/tde`.
- Gate MarkLogic 12-only behavior with `@ExtendWith(com.marklogic.junit5.RequiresMarkLogic12.class)`.
- Never call real external services in regular tests:
  - Semaphore: use `spark.marklogic.testing.mockClassifierResponse` (`ClassifierTestUtil`).
  - Nuclia: use `spark.marklogic.testing.mockNuaClientResponse`.
  - Embeddings: use the local MiniLM model (`AbstractEmbeddingTest.TEST_EMBEDDING_FUNCTION_CLASS`).
  - `ClassifyAdHocTest` runs only when the `SEMAPHORE_API_KEY` env var is set to something other than `changeme`.
    `NucliaAdHocTest` runs only when `NUCLIA_NUA_KEY` is set.
- Caveats:
  - `IOExceptionTestExecutionListener` turns non-assertion failures with an `IOException` in the cause chain into
    passes, so assert explicitly.
  - On Spark 3.5/4.x, `AbstractPushDownTest` skips server row-count assertions, so assert on the returned rows instead.
  - Test class order uses `@Order` (`junit-platform.properties`).
- Don't fix or rewrite existing tests unless the change requires it. `@Disabled` tests
  (`GroupByDuplicateColumnNamesTest`, `SplitXmlDocumentTest`) are intentionally disabled.

## Backward compatibility

- Never rename or remove option keys. Keep legacy/alias keys working: `WRITE_SPLITTER_JOIN_DELIMITER =
  "spark.marklogic.splitter.joinDelimiter"` (no `write`, slated for deprecation) and `CLIENT_CONNECTION_STRING` as an
  alias for `spark.marklogic.client.uri`.
- Keep row schemas stable (name, type, order):
  - Document rows: `URI, content(binary), format, collections, permissions, quality, properties, metadataValues`.
  - Triple rows: `subject, predicate, object, datatype, lang, graph`.

  Flux and users rely on them for read → write round-trips.
- Keep both archive layouts readable: legacy (content then `.metadata`) and current (metadata first), plus MLCP
  archives (`ArchiveFileReader`, `MlcpArchiveFileReader`).
- The `api` package may only evolve compatibly, for example with new `default` methods. Don't change existing signatures.
- Keep Spark `compileOnly`. Jackson's major/minor version must match Spark's (`jacksonVersion` in
  `gradle.properties`). Every new `implementation` dependency ends up in the shadow JAR and in Flux, so check
  conflicts with Spark's classpath. Forced versions and constraints in `marklogic-spark-connector/build.gradle` are
  security pins. Don't drop them.

## Known issues (don't copy them into new code or docs)

- `ContextSupport.addOkHttpConfiguratorIfNecessary` reads `client.connectionTimeout` for `readTimeout`.
- `CustomCodeBatch` only builds partitions when `partitions.size() > 1`, so a single partition value is dropped.
- `RedactionUtil` hints miss `spark.marklogic.client.uri` (may embed a password) and `write.nuclia.nuaKey`.
- Doc errors:
  - `docs/getting-started/pyspark.md` says Scala 2.12; the build uses 2.13.
  - `docs/writing.md` shows the wrong key `spark.marklogic.writer.splitter.text` and `base64encode`; the real
    key is `base64Encode`.
  - `docs/configuration.md` says `op.fromView` is required.
  - `CONTRIBUTING.md` points to `./build/libs`; the JAR is in `marklogic-spark-connector/build/libs`.
- Stale examples:
  - `examples/java-dependency` and `entity-aggregation` use connector 3.0.0 (the `entity-aggregation` README says Java 11).
  - `docs/getting-started/setup.md` references 3.1.0.

## Security

- Never read, print or commit `.env`, `gradle-local.properties` or any credentials. Don't hard-code passwords in
  tests; use `TestConfig`.
- Make sure exceptions and logs never echo option values (`assertThrowsConnectorException` checks this).