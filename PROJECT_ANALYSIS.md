# Project analysis: MarkLogic Connector for Apache Spark

## Review status

**COMPLETE - static analysis with declared exclusions.** The 603-file baseline
is accounted for: 548 text reviews (credential values withheld as noted),
54 binary/compressed metadata inspections and 1 protected environment file
excluded from content review. No build, test, deployment, container, dependency
installation or external-service call has been run. This report is the only
repository file created or modified by this analysis.

The initial worktree is on `develop`, with an existing untracked `.github/`
directory. Those existing files must be preserved. Inventory discovery found
603 tracked or non-ignored, non-generated files before creating this report.
The report itself is an output, not part of that baseline.

Generated output (`build/`, `**/build/`, `.gradle/`, MarkLogic logs and
`sbom.spdx.json`) is excluded. `.env`, local credential overrides and private
keys are not read. Configuration examples in this report use placeholders,
never credential values.

Evidence labels used below:

- **Documented:** a statement in project documentation.
- **Implemented:** a statement verified in production code/configuration.
- **Asserted:** a statement verified by reading test assertions, not executing them.
- **Inferred:** an interpretation that is not directly established by an assertion.
- **Metadata-only:** binary/compressed structure inspected without decoding payloads.
- **Excluded:** protected content deliberately not read.

## 1. TL;DR

This is a Java Spark DataSource V2 connector, not a standalone server. It maps
Optic results, document searches, custom server-side code and files into Spark
rows, and writes rows/documents/triples to MarkLogic or files. The write pipeline
can extract text, split it, classify it and generate vectors; NUA is a separate
remote-processing branch. The current build uses Java17, Spark4.2/Scala2.13 and
connector3.2-SNAPSHOT.

Start with the routing/schema contracts in section5, then the feature-to-test
map in section6 and exact option contracts in section7. The main contributor
hazards are external test-app dependencies, driver/executor serialization,
legacy archive/option compatibility, and confusing finite microbatches or
deferred file IO with CDC/exactly-once processing.

Static inspection identifies independently miswired read-timeout configuration
and a dropped singleton custom-code batch partition value. It also exposes
important evidence limits: current Spark pushdown tests bypass server-row-count
assertions, and an integration extension suppresses some IO failures. No claim
of runtime correctness, measured performance or passing tests is made.
Section14 reconciles every baseline path and records the deliberate content
exclusions; no required text review remains outstanding.

## 2. What the connector does and system requirements

The connector connects Apache Spark reads and writes to MarkLogic
([README.md:3](README.md#L3)). The current introduction documents Spark 4.0+,
Java 17+ when using Java, MarkLogic 9.0-9+ for writing and 10.0-9+ for reading;
Spark 3 users are directed to connector 2.x
([docs/index.md:13](docs/index.md#L13)).

**Implemented build baseline:** this checkout is `3.2-SNAPSHOT`, compiles/tests
against Spark `4.2.0` artifacts for Scala `2.13`, and sets both Java toolchain
and source/target compatibility to 17
([gradle.properties:1](gradle.properties#L1),
[connector build:47](marklogic-spark-connector/build.gradle#L47),
[root build:21](build.gradle#L21)). This is not runtime verification of the
entire documented Spark 4.0+ or MarkLogic version range.

Target users include Spark/PySpark data engineers importing arbitrary data into
MarkLogic, analysts querying Optic views, and teams exporting or moving
documents with metadata. Documented read inputs are Optic rows, custom
JavaScript/XQuery results, document searches, and local/HDFS/S3 files
([reading.md:10](docs/reading-data/reading.md#L10)). The writing guide covers
arbitrary rows as JSON, binary-file/document rows, custom server-side processing,
URI/metadata controls, splitting and embedding
([writing.md:16](docs/writing.md#L16)).

## 3. Repository layout

```text
.
|-- marklogic-spark-connector/  Java connector, resources and test suite
|-- test-app/                  Deployable MarkLogic test databases, modules and fixtures
|-- docs/                      Jekyll user guide and site configuration
|-- examples/                  Standalone getting-started, Java and aggregation projects
|-- docker/caddy/config/        Test REST-server reverse proxies
|-- gradle/wrapper/             Root Gradle distribution bootstrap
|-- build.gradle               Shared Java/test/Jacoco/Sonar configuration
|-- gradle.properties          Shared dependency and build properties
|-- settings.gradle            Two included subprojects
`-- Jenkinsfile                CI tests, snapshot publication and regressions
```

The two modules are explicitly included in
[settings.gradle:6](settings.gradle#L6). Examples are separate Gradle builds,
not included root subprojects.

## 4. Build, versions, CI and local development

### Declared versions and packaging

| Component | Declared baseline | Evidence |
| --- | --- | --- |
| Connector / Spark / Jackson | `3.2-SNAPSHOT` / `4.2.0` / `2.21.5`; Jackson major/minor must match Spark | [gradle.properties:1](gradle.properties#L1) |
| Java | Toolchain, source and target 17 | [build.gradle:21](build.gradle#L21) |
| Scala artifact line | `spark-sql_2.13`, compile-only and test dependency; excludes `rocksdbjni` | [connector build:47](marklogic-spark-connector/build.gradle#L47) |
| MarkLogic Java Client | `8.1.0` | [connector build:55](marklogic-spark-connector/build.gradle#L55) |
| LangChain4j | `1.17.2`; test MiniLM model deliberately pinned to `1.14.1-beta24` for CI GLIBC compatibility | [gradle.properties:5](gradle.properties#L5), [connector build:100](marklogic-spark-connector/build.gradle#L100) |
| Tika / Semaphore | `3.3.2` / `5.10.0` | [gradle.properties:3](gradle.properties#L3) |
| Jena / JDOM / Jaxen | `5.6.0` / `2.0.6.1` / `2.0.0` | [connector build:61](marklogic-spark-connector/build.gradle#L61) |
| OkHttp / SSE | `5.4.0`; OkHttp itself compile-only because the Java Client provides it | [connector build:83](marklogic-spark-connector/build.gradle#L83) |
| Gradle / Shadow | Wrapper `8.14.3` / plugin `9.2.1` | [wrapper:3](gradle/wrapper/gradle-wrapper.properties#L3), [connector build:2](marklogic-spark-connector/build.gradle#L2) |
| Test application deployer | ml-gradle `6.2.0`; test ml-app-deployer `6.2.0`, marklogic-junit5 `2.0.0`, JUnit platform launcher `6.0.3` | [test-app build:2](test-app/build.gradle#L2), [connector build:94](marklogic-spark-connector/build.gradle#L94) |

Spark and Jackson databind are not bundled as connector implementation
dependencies. Tika core is included; Microsoft/PDF parsers are test dependencies,
with production applications such as Flux expected to supply parsers
([connector build:44](marklogic-spark-connector/build.gradle#L44)).
The shadow JAR has an empty classifier, and its variant is excluded from Maven
publication. No explicit package relocations are configured in the reviewed
root/module build files; ordinary Java, source and Javadoc artifacts are
published ([connector build:131](marklogic-spark-connector/build.gradle#L131)).
Resolution rules also force selected PDFBox, Bouncy Castle, Log4j, LZ4 and Netty
versions, and constrain Thrift; these are declared overrides, not an audited
resolved dependency graph ([connector build:6](marklogic-spark-connector/build.gradle#L6)).

### Local commands (recommended, NOT executed)

Use Java 17. Create a private, ignored `gradle-local.properties` containing
`mlPassword=<admin-password>`; do not commit it. Then, only in an approved
development environment:

```sh
docker compose up -d --build
./gradlew -i mlDeploy
./gradlew test
./gradlew test jacocoTestReport
```

The test app is checked at `http://localhost:8016`; the regular application port
is 8015. Seed data targets the test content database. Caddy forwards 8115/8116 to
8015/8016. Docker declares one MarkLogic service, with image and log location
selected by `MARKLOGIC_IMAGE` and `MARKLOGIC_LOGS_VOLUME`; `.env` was not read
([CONTRIBUTING.md:23](CONTRIBUTING.md#L23),
[test-app properties:2](test-app/gradle.properties#L2),
[docker-compose.yaml:3](docker-compose.yaml#L3),
[Caddyfile:3](docker/caddy/config/Caddyfile#L3)).

Gradle uses JUnit Platform and finalizes tests with `jacocoTestReport`.
The coverage verification minimum is `0.0`, with an explanatory comment that
verification is disabled; do not treat this as an enforced quality threshold
([build.gradle:46](build.gradle#L46)). Connector compilation enables
`-Xlint:unchecked`, `-Xlint:deprecation`, and `-Werror`
([connector build:137](marklogic-spark-connector/build.gradle#L137)).
For IDE-run tests use the same three exports as Gradle:

```text
--add-exports=java.base/sun.nio.ch=ALL-UNNAMED
--add-exports=java.base/sun.util.calendar=ALL-UNNAMED
--add-exports=java.base/sun.security.action=ALL-UNNAMED
```

The Gradle test JVM also uses `-Xmx6g -Xms3g`; the Gradle daemon property is
`-Xmx4g` ([connector build:118](marklogic-spark-connector/build.gradle#L118),
[gradle.properties:31](gradle.properties#L31)).

Developer PySpark and submission workflows:

```sh
./gradlew clean shadowJar
pyspark --jars marklogic-spark-connector/build/libs/marklogic-spark-connector-3.2-SNAPSHOT.jar
pyspark --master spark://<master>:7077 --jars marklogic-spark-connector/build/libs/marklogic-spark-connector-3.2-SNAPSHOT.jar
spark-submit --master spark://<master>:7077 --jars marklogic-spark-connector/build/libs/marklogic-spark-connector-3.2-SNAPSHOT.jar marklogic-spark-connector/src/test/python/test_program.py
```

The contributor guide's manual Java submission procedure temporarily moves
`TestProgram` from test to main sources, builds, runs `spark-submit --class
com.marklogic.spark.TestProgram`, then moves it back. This review has not
performed that procedure. The getting-started deployment is a different app on
8003, not the test server on 8016
([CONTRIBUTING.md:190](CONTRIBUTING.md#L190),
[docs setup:44](docs/getting-started/setup.md#L44)).

### CI

Jenkins has `tests`, `publish` (develop only), and conditional `regressions`
stages. It waits for MarkLogic twice, checks connections, deploys, and reloads
data a second time as a documented workaround for duplicate Optic rows.
Tests run through `./gradlew clean test jacocoTestReport || true`, followed by
JUnit result collection. **Inferred risk:** the shell exit status alone does
not enforce successful testing; result collection and pipeline policy matter.
No CI result was queried ([Jenkinsfile:3](Jenkinsfile#L3),
[Jenkinsfile:61](Jenkinsfile#L61)).

Deployment conditionally includes the MarkLogic-12-only schema directory when
the reported server version starts with `12.`. The `reloadTestData` task clears
the test content database before reloading; it is destructive and must not be
run against an unintended environment
([test-app build:10](test-app/build.gradle#L10)).

## 5. Architecture

### Implemented routing and contracts

The service-provider entry registers `com.marklogic.spark.DefaultSource`.
`DefaultSource` implements `TableProvider` and `DataSourceRegister`, advertising
`marklogic` and external schemas. Routing is ordered: Spark `path`/`paths`
selects the file table; document selectors select `DocumentTable`; triple
selectors select that table with the RDF schema; otherwise Optic/custom code or
the write context selects `MarkLogicTable`
([service registration:1](marklogic-spark-connector/src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister#L1),
[DefaultSource:39](marklogic-spark-connector/src/main/java/com/marklogic/spark/DefaultSource.java#L39)).
These routes are not independent flags that can be freely combined.

| Package/area | Responsibility and implementation contract |
| --- | --- |
| Main Spark package | Registration, table routing, option/context parsing, client construction, JSON row serialization, errors and JVM-local progress counters |
| `reader/optic` | Scan builder implements filter, limit, Top-N, aggregate and column-pruning pushdowns; serializable plans/partitions/buckets; row-ID ranges at one server timestamp |
| `reader/filter` | Parameterized comparisons/null predicates and nested boolean filters; escaped SQL LIKE conditions; nested LIKE expressions are left to Spark |
| `reader/document` | Fixed eight-field document schema; DMSDK forest discovery; URI-range partition planning; URI enumeration followed by document POST searches; secondary URI expansion |
| `reader/customcode` | Driver-side partition discovery, executor-side eval/invoke, default single-string schema or JSON conversion against an explicit schema |
| `reader/file` and `reader/file/xml` | Hadoop/Spark file indexing, whole-file partition assignment, generic/GZIP/ZIP/archive/MLCP/JSON-lines/RDF readers, aggregate XML splitting |
| `writer` and `writer/document` | Row-to-document conversion, URI/metadata construction, DMSDK writes, failure isolation/retry and commit aggregation |
| `writer/customcode` | URI strings or JSON rows/arrays passed as external variables, batch and streaming writer factories |
| `writer/rdf` | RDF rows accumulated into up-to-100-triple XML documents per graph; graph documents created during driver commit |
| `spark/api` | Public document-write and file-write callbacks |
| `writer/file` | Batch-only file export; URI-to-Hadoop-path mapping, content formatting, GZIP-per-document, ZIP-per-partition, RDF streaming serialization, archive metadata names and progress callbacks |
| `core` | Mutable `DocumentInputs`/`ChunkInputs` flowing through extraction, splitting, classification and embeddings, or Nuclia processing |
| `core/splitter` | Text selection and chunk assembly into source JSON/XML or sidecars |
| `core/embedding` | Select existing JSON/XML chunks; mutate them with vector/model-name fields; optional base64 encoding |
| `core/classifier` | Semaphore configuration, single-document/multi-article classification, one refresh/retry on an HTTP-401-like error |
| `core/extraction` | Tika text/metadata extraction; namespace mapping for extracted XML metadata |
| `core/nuclia` | NUA upload, processing submission, polling, SSE collection and extraction of text/chunks/vectors |
| `langchain4j` | Recursive/regex/custom splitters and reflective embedding-model construction; vector batching and prompt prefix |
| `spark/dom` | Hardened DOM/JAXP factories, XPath compilation and namespace mappings |

The document schema is ordered `URI:string`, `content:binary`, `format:string`,
`collections:array<string>`, `permissions:map<string,array<string>>`,
`quality:int`, `properties:string` (XML), `metadataValues:map<string,string>`.
The RDF schema is `subject,predicate,object,datatype,lang,graph`, all strings
([DocumentRowSchema:18](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentRowSchema.java#L18),
[TripleRowSchema:15](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/TripleRowSchema.java#L15)).
Current generic/ZIP/aggregate readers emit document rows, not Spark's
four-column `binaryFile` rows; the writer separately accepts Spark binary-file
rows as an input format.

Optic partitionability is currently detected by a textual `op.fromView`
substring. It uses the internal `viewinfo` endpoint and `columnInfo`, then
`RowManager.resultDoc` for each bucket. Non-fromView plans are exported through
server eval and read in one request
([PlanAnalyzer:39](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanAnalyzer.java#L39),
[OpticReadContext:104](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticReadContext.java#L104)).
Top-N/limit and aggregates can be partial: Spark must merge results across
requests. A plain sort is not equivalent to Top-N pushdown
([OpticScanBuilder:115](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticScanBuilder.java#L115)).

### Streaming is two different features

- **Spark microbatch reads:** implemented for Optic buckets and custom-code
  partitions; the lists are finite, not a demonstrated CDC feed. Offset commit
  only logs, and checkpoint paths are not used by those implementations.
- **Spark streaming writes:** `MarkLogicWrite` implements `StreamingWrite`
  alongside `BatchWrite`; factories also implement `StreamingDataWriterFactory`.
  Epoch IDs are not used to deduplicate writes. **Inferred:** do not promise
  exactly-once behavior without an idempotent URI strategy and restart tests.
- **Document and file reads:** their reviewed scans implement batch conversion,
  not `toMicroBatchStream`. A capability declaration is not sufficient proof:
  `DocumentTable` advertises batch writes but its `newWriteBuilder` returns null;
  normal writes route through `MarkLogicTable`.
- **`spark.marklogic.streamFiles`:** deferred byte-stream I/O, not Structured
  Streaming. Import rows serialize `FileContext`; the writer reopens the file
  and sends one PUT per document. Export rows initially hold URIs and defer
  fetching document content to the writer. Only enable it for a supported
  reader/writer pairing.

Evidence: [OpticMicroBatchStream:26](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticMicroBatchStream.java#L26),
[CustomCodeMicroBatchStream:18](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeMicroBatchStream.java#L18),
[MarkLogicWrite:29](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/MarkLogicWrite.java#L29),
[DocumentTable:21](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentTable.java#L21),
[DocumentRowConverter:122](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/document/DocumentRowConverter.java#L122).

### Read path

```mermaid
flowchart TD
  A["spark.read / readStream.format(marklogic)"] --> B["DefaultSource: inferSchema / getTable"]
  B --> C{"Route by options"}
  C -->|Optic| D["MarkLogicTable -> OpticScanBuilder -> OpticScan"]
  D --> E["OpticBatch or finite OpticMicroBatchStream"]
  E --> F["PlanAnalysis.Partition / buckets -> OpticPartitionReader"]
  F --> G["DatabaseClient RowManager.resultDoc -> Spark JacksonParser"]
  C -->|Documents or triples| H["DocumentTable -> DocumentScan -> DocumentBatch"]
  H --> I["DMSDK forest config + search estimate/timestamp"]
  I --> J["ForestPartition -> UriBatcher"]
  J --> K["DocumentManager POST search / triple Optic query"]
  C -->|Custom code| L["CustomCodeScan -> Batch or finite MicroBatchStream"]
  L --> M["Driver partition eval -> executor eval/invoke with PARTITION"]
  M --> N["ServerEvaluationCall -> URI strings or schema-based JSON rows"]
  C -->|path / paths| O["MarkLogicFileTable -> FileScan -> FileBatch"]
  O --> P["Spark/Hadoop file index -> whole-file FilePartition"]
  P --> Q["File reader: generic / ZIP / GZIP / XML / RDF / archive"]
  Q --> R["Document rows or six-column RDF rows"]
```

See entry-point and reader references above. Files are assigned whole to
partitions; this is not a splittable block reader for one huge file. Document
read batches default to 500; Optic batches default to 100000; custom-code reads
default to 1 for progress accounting, not request batching. Driver contexts and
factories must serialize; live clients/readers belong on executors.

### Write path and enrichment order

```mermaid
flowchart TD
  A["DataFrame.write / writeStream.format(marklogic)"] --> B["DefaultSource / MarkLogicTable"]
  B --> C["MarkLogicWriteBuilder -> MarkLogicWrite"]
  C -->|Standard documents| D["WriteBatcherDataWriter"]
  D --> E["RowConverter: arbitrary / binaryFile / document / RDF"]
  E --> F["DocumentInputs"]
  F --> G{"Configured pipeline"}
  G -->|Standard| H["Tika extraction -> splitting -> classification -> embeddings"]
  G -->|NUA key / mock| I["Nuclia upload / poll / SSE -> optional classification"]
  G -->|None| J["DocBuilder: URI + metadata"]
  H --> J
  I --> J
  J --> K["Source / extracted-text / chunk-sidecar write operations"]
  K --> L["DMSDK WriteBatcher; optional incremental filter"]
  D -->|streamFiles| M["Reopen input stream -> per-document PUT"]
  C -->|Custom code| N["CustomCodeWriter: batch strings / JSON -> eval or invoke"]
  C --> O["Commit: flush tail batches; aggregate WriteResults; callbacks"]
  A -->|path target| P["MarkLogicFileTable -> DocumentFileBatch"]
  P --> Q["Document / GZIP / ZIP / RDF file writer -> Hadoop filesystem"]
```

The standard pipeline is ordered extraction -> splitting -> document/chunk
classification -> embeddings. If there is an embedding model without a
splitter, an explicit chunks JSON Pointer or XPath is required. Presence of a
Nuclia key switches to a different pipeline, bypassing Tika, local splitter and
local embedder configuration; classification can still follow
([DocumentPipelineFactory:30](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipelineFactory.java#L30),
[DocumentPipeline:102](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipeline.java#L102)).
This integration uploads document bytes to an external service when executed;
this review made no such call.

Splitter selection is XPath -> JSON Pointers -> text flag. Recursive splitting
defaults to 1000 characters, overlap 0; regex and custom `DocumentSplitter`
implementations are alternatives. Empty text yields no chunks. Sidecars default
to one chunk each; zero adds chunks to source JSON/XML, or collects all chunks
in one sidecar for other formats. Source content remains in the iterator, and
sidecar permissions inherit explicit write permissions unless overridden.
JSON uses `chunks` (or `splitter-chunks` on collision), `text`, `source-uri`,
`_vector`, `model-name`; XML vectors have `xml:lang="zxx"`
([DocumentSplitterFactory:18](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/splitter/DocumentSplitterFactory.java#L18),
[ChunkAssemblerFactory:12](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/ChunkAssemblerFactory.java#L12),
[AbstractChunkDocumentProducer:26](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/AbstractChunkDocumentProducer.java#L26),
[JsonChunk:21](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/JsonChunk.java#L21),
[DOMChunk:62](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/DOMChunk.java#L62)).

The embedder loads a no-argument `Function<Map<String,String>,EmbeddingModel>`
using the thread context class loader (fallback: factory class loader), calls
`apply` with suffix-stripped custom options, and batches `embedAll` calls
(default 1). Prompts retain whitespace. A custom splitter instead requires a
public Map constructor. These extension classes must be on executor classpaths
([Langchain4jFactory:64](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/Langchain4jFactory.java#L64),
[EmbeddingGenerator:46](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/embedding/EmbeddingGenerator.java#L46)).

File exports do not implement transaction rollback: abort methods are no-ops.
Local document files use overwriting `FileOutputStream`; nonlocal document
files use Hadoop `create(path,false)`. ZIP files use `create(path,true)`.
Archive metadata is written **before** content and can encode the actual
format as `<URI>.<FORMAT>.metadata`; import also recognizes the legacy name.
Streaming archives query format using indexes to work around a documented
server response-header issue and fetch metadata separately when requested
([DocumentFileWriter:79](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriter.java#L79),
[ZipFileWriter:134](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ZipFileWriter.java#L134),
[MetadataEntryName:31](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/MetadataEntryName.java#L31)).
The ZIP warning threshold counts raw content and metadata entries; listener
progress counts document URIs and always reports a final count at commit.

NUA failures are intentionally best-effort in several paths: timeout returns
no enrichment; IO/interruption in the processor logs a warning and retains the
original document. Its SSE results are buffered in memory, not consumed as a
backpressured Spark stream. Multiple embeddings create separate chunks with the
same text; an empty embeddings array currently creates none
([DefaultNuaClient:120](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/DefaultNuaClient.java#L120),
[NucliaDocumentProcessor:33](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NucliaDocumentProcessor.java#L33),
[NucliaEventCollector:30](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NucliaEventCollector.java#L30)).

## 6. Feature catalog

The **asserted behavior** column describes source assertions, not executed
results. Full per-file test/fixture records, including weaker assertions, are
in section14. Option keys below use the `spark.marklogic.` prefix unless noted.

| Feature | Entry/options | Main implementation | Asserted behavior and limits | Documentation |
| --- | --- | --- | --- | --- |
| Connection/authentication | `client.*`,URI or connection string | [ContextSupport](marklogic-spark-connector/src/main/java/com/marklogic/spark/ContextSupport.java#L69) | [BuildConnectionPropertiesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/BuildConnectionPropertiesTest.java#L1) checks property construction; [ReadRowsWithBasicAuthTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithBasicAuthTest.java#L1) reads after changing server auth;not a multi-host/TLS matrix | [Configuration](docs/configuration.md#L1) |
| Optic row reads/schema | `read.opticQuery`,external schema | [DefaultSource](marklogic-spark-connector/src/main/java/com/marklogic/spark/DefaultSource.java#L154),[SchemaInferrer](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/SchemaInferrer.java#L79) | [ReadRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsTest.java#L1),[ReadRowsWithInferredSchemaTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithInferredSchemaTest.java#L31) check values/types/nulls;allTypes gatedML12 | [Optic](docs/reading-data/optic.md#L1) |
| Optic partitioning/buckets | `read.numPartitions`,`read.batchSize` | [PlanAnalyzer](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanAnalyzer.java#L39),[PlanAnalysis](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanAnalysis.java#L1) | [CalculatePartitionsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/CalculatePartitionsTest.java#L15) asserts exact arithmetic boundaries;[ReadWithAccessorOtherThanFromViewTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadWithAccessorOtherThanFromViewTest.java#L1) covers alternative accessors;not a scale benchmark | [Optic](docs/reading-data/optic.md#L62) |
| Filters/projections/Top-N | Spark filter/select/orderBy/limit | [OpticScanBuilder](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticScanBuilder.java#L1),[FilterFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/FilterFactory.java#L1) | [PushDownFilterTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownFilterTest.java#L1),[PushDownOrderByAndLimitTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownOrderByAndLimitTest.java#L1) assert values;traffic helpers inactive on currentSpark;projection server-column assertion absent | [Optic](docs/reading-data/optic.md#L1) |
| Grouped aggregates/pivot | Spark groupBy/agg/pivot;`read.pushDownAggregates` | [OpticReadContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticReadContext.java#L201),[PlanUtil](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanUtil.java#L1) | [PushDownGroupByManyAggregatesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByManyAggregatesTest.java#L1),[PushDownPivotTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownPivotTest.java#L1);empty-group aggregates are rejected for pushdown,not inferred from a count test name | [Optic](docs/reading-data/optic.md#L1) |
| Document search/metadata | `read.documents.*`,`read.snapshot` | [DocumentContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentContext.java#L41),[ForestReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReader.java#L1) | [ReadDocumentRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadDocumentRowsTest.java#L1),[ReadDocumentRowsWithMetadataTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadDocumentRowsWithMetadataTest.java#L1) assert rows/categories;no concurrent-update snapshot proof | [Documents](docs/reading-data/documents.md#L1) |
| Secondary URI expansion | `read.secondaryUris.*` | [ForestReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReader.java#L1),[ServerEvaluationCallFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/ServerEvaluationCallFactory.java#L110) | [ReadUrisViaSecondaryQueryTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadUrisViaSecondaryQueryTest.java#L1) asserts related author URIs;implementation appends without explicit deduplication | [Documents](docs/reading-data/documents.md#L1) |
| Custom-code reads | `read.invoke/javascript/xquery/*File`,`read.partitions.*` | [CustomCodeBatch](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeBatch.java#L17),[CustomCodePartitionReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodePartitionReader.java#L31) | [ReadWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/customcode/ReadWithCustomCodeTest.java#L1) covers selectors,vars and schemas;singleton batch partition preservation lacks focused assertion | [Custom code](docs/reading-data/custom-code.md#L1) |
| Finite microbatch reads | `readStream`,Optic/custom partitions | [OpticMicroBatchStream](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticMicroBatchStream.java#L26),[CustomCodeMicroBatchStream](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeMicroBatchStream.java#L18) | [ReadStreamOfRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadStreamOfRowsTest.java#L1),[ReadStreamWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/customcode/ReadStreamWithCustomCodeTest.java#L1) assert finite results;no CDC/restart guarantee | [Optic](docs/reading-data/optic.md#L1),[Custom code](docs/reading-data/custom-code.md#L1) |
| Generic/GZIP/ZIP/JSONL/XML files | Spark path(s),`read.files.*`,`read.aggregates.xml.*`,`read.zip.*` | [FilePartitionReaderFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FilePartitionReaderFactory.java#L25) | [ReadGenericFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadGenericFilesTest.java#L1),[ReadJsonLinesFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadJsonLinesFilesTest.java#L1),[ReadZipBombProtectionTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadZipBombProtectionTest.java#L1) cover content,errors and limits;not a large-file memory test | [Files](docs/reading-data/reading-files/reading-files.md#L1),[ZIP](docs/reading-data/reading-files/zip-files.md#L1) |
| Flux/MLCP archives | `read.files.type=archive/mlcp_archive`,`read.archives.categories` | [ArchiveFileReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/ArchiveFileReader.java#L47),[MlcpArchiveFileReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MlcpArchiveFileReader.java#L34) | [ReadArchiveFileTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadArchiveFileTest.java#L1),[ReadMlcpArchiveFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadMlcpArchiveFilesTest.java#L1) cover legacy/current ordering,metadata and missing entries;metadata-values helper only prints | [File overview](docs/reading-data/reading-files/reading-files.md#L1) |
| RDF files/MarkLogic triples | `read.files.type=rdf`,`read.triples.*` | [RdfFileReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfFileReader.java#L1),[OpticTriplesReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/OpticTriplesReader.java#L57) | [ReadRdfFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadRdfFilesTest.java#L1),[ReadTriplesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/triples/ReadTriplesTest.java#L1) assert six-field values/graphs;malformed parsing can emit partial rows before recovery | [RDF](docs/reading-data/reading-files/rdf-data.md#L1) |
| Arbitrary/file/document writes | `write.*`,URI/root/metadata settings | [RowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/RowConverter.java#L1),[DocBuilder](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/DocBuilder.java#L1) | [WriteRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsTest.java#L1),[WriteDocumentRowsToMarkLogicTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/document/WriteDocumentRowsToMarkLogicTest.java#L1),[WriteRowsWithUriTemplateTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsWithUriTemplateTest.java#L1) assert content,metadata,URI failures;input schemas differ | [Writing](docs/writing.md#L1) |
| Retry,failed archives,listeners | `write.abortOnFailure`,`write.archivePathForFailedDocuments`,`write.listener.*` | [WriteBatcherDataWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteBatcherDataWriter.java#L1),[BatchRetrier](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/BatchRetrier.java#L1) | [WriteArchiveOfFailedDocumentsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteArchiveOfFailedDocumentsTest.java#L28),[WriteWithBatchListenerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteWithBatchListenerTest.java#L1) assert counts,failed URIs/callbacks;no rollback | [Writing](docs/writing.md#L1) |
| Incremental writes | `write.incremental*`,`write.logSkippedDocuments` | [WriteContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteContext.java#L137),Java Client filter | [IncrementalWriteTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/IncrementalWriteTest.java#L19):200 first writes,200 identical reimport skips,invalid-filter32failures;[BuildIncrementalWriteFilterTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/BuildIncrementalWriteFilterTest.java#L35) checks option forwarding,not hash implementation | [Option declarations](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L674);guide coverage is not exhaustive |
| Custom-code/streaming writes | `write.invoke/javascript/xquery/*File`,external vars,`writeStream` | [CustomCodeWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/customcode/CustomCodeWriter.java#L52),[MarkLogicWrite](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/MarkLogicWrite.java#L29) | [ProcessMultipleRowsWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/customcode/ProcessMultipleRowsWithCustomCodeTest.java#L1),[WriteStreamOfRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteStreamOfRowsTest.java#L1);batch tails/results asserted,not exactly-once recovery | [Writing](docs/writing.md#L1) |
| RDF writes/graphs | Six-string RDF schema,`write.graph/graphOverride` | [RdfRowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/RdfRowConverter.java#L39),[GraphWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/GraphWriter.java#L1) | [WriteTriplesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/rdf/WriteTriplesTest.java#L1),[WriteQuadsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/rdf/WriteQuadsTest.java#L1) assert triple/graph outcomes;one permissions loop repeats G3 instead of default graph | [Writing](docs/writing.md#L1) |
| File export/deferred content | Write path,`write.files.*`,`streamFiles` | [DocumentFileWriterFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriterFactory.java#L31),[DocumentRowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/document/DocumentRowConverter.java#L122) | [WriteArchiveTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteArchiveTest.java#L1),[ZipFileWriterListenerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/ZipFileWriterListenerTest.java#L1),[StreamArchiveWithBinaryExtensionsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/StreamArchiveWithBinaryExtensionsTest.java#L1) assert format/metadata/callback behavior;not atomic exports | [Generic files](docs/reading-data/reading-files/generic-file-support.md#L1),[option declarations](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L415) |
| Text extraction/splitting | `write.extractedText*`,`write.splitter.*` | [DocumentPipeline](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipeline.java#L102),[Langchain4jFactory](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/Langchain4jFactory.java#L33) | [WriteExtractedTextTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/document/WriteExtractedTextTest.java#L1),[SplitJsonDocumentTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/SplitJsonDocumentTest.java#L1),[SplitXmlDocumentTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/SplitXmlDocumentTest.java#L1) assert text,chunks,sidecars and failures;XPath2case disabled | [Writing](docs/writing.md#L1) |
| Embeddings/vectors | `write.embedder.*`,custom model class | [EmbeddingGenerator](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/embedding/EmbeddingGenerator.java#L1),[ChunkSelectorFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/ChunkSelectorFactory.java#L12) | [AddEmbeddingsToJsonTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsToJsonTest.java#L1),[AddEmbeddingsToXmlTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsToXmlTest.java#L1) assert vectors/names/metadata and ML12typed384D rows;not semantic quality;some negative XML selectors obsolete | [Writing](docs/writing.md#L1) |
| Semaphore classification | `write.classifier.*` | [TextClassifierFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TextClassifierFactory.java#L22),[TokenRefreshHandler](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TokenRefreshHandler.java#L1) | [AddClassificationToJsonTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/AddClassificationToJsonTest.java#L1),[TokenRefreshHandlerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/core/classifier/TokenRefreshHandlerTest.java#L1) cover mocks and retry discrimination;live ad-hoc assertions weak | [Option declarations](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L603) |
| NUA remote enrichment | `write.nuclia.*` | [DefaultNuaClient](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/DefaultNuaClient.java#L1),[NucliaDocumentProcessor](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NucliaDocumentProcessor.java#L33) | [ProcessWithNucliaTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/nuclia/ProcessWithNucliaTest.java#L1) asserts mocked JSON/XML chunks,metadata,vectors and permissions;does not exercise upload/poll/SSE/timeouts | [Option declarations](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L574) |

## 7. Options reference

This reference accounts for **175 public string constants and one private
naming prefix** in [Options.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L8),
plus literal/delegated settings below. Each row identifies its exact key,
consumer, value contract, default and dependencies. A trailing `<name>` or
`<prefix>` means a suffix appended to the declared prefix, not a literal key.
**None** means the connector supplies no value; **delegated** means validation
or a default belongs to the named library, not to a constant declaration.
Unless a row says required, settings are optional within their selected mode.

**Shared rules and exceptions.** Most keys are case-sensitive because the
connector recovers Spark's case-sensitive option map. `Context` string getters
trim and default blanks; raw map consumers preserve values. Its boolean getter
treats unrecognized nonblank values as false. Its numeric getter parses a long
without trimming, exempts the default/sentinel from minimum checks, and may
cast to int without an upper-bound check. Do not generalize these rules to
direct comparisons, ZIP limits or file partition parsing
([Context:19](marklogic-spark-connector/src/main/java/com/marklogic/spark/Context.java#L19)).
CSV-style lists generally do not trim each item; transform delimiters are Java
regular expressions, not literal separators.

### Connection and shared read controls

Consumers: **C** =
[ContextSupport](marklogic-spark-connector/src/main/java/com/marklogic/spark/ContextSupport.java#L69)
and Java Client `DatabaseClientFactory`; **D** =
[DefaultSource](marklogic-spark-connector/src/main/java/com/marklogic/spark/DefaultSource.java#L89);
**O** =
[OpticReadContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticReadContext.java#L54)
and [OpticScanBuilder](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticScanBuilder.java#L222);
**F** =
[FileBatch](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileBatch.java#L53)
and [file partition helper](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileUtil.java#L77).
Definitions: [connection/read constants](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L8).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `CLIENT_AUTH_TYPE` | `spark.marklogic.client.authType` | C | String; `digest`; other algorithms/credentials validated by Java Client and server |
| `CLIENT_CONNECTION_TYPE` | `spark.marklogic.client.connectionType` | C | String; `gateway`; `direct` enables direct host connections; Java Client validates |
| `CLIENT_DATABASE` | `spark.marklogic.client.database` | C | String; none; otherwise app-server/Java Client database behavior |
| `CLIENT_HOST` | `spark.marklogic.client.host` | C | String; no connector default; needed unless connection information is supplied another way; direct partition host can override |
| `CLIENT_PASSWORD` | `spark.marklogic.client.password` | C | Secret string; none; auth-dependent, not universally required |
| `CLIENT_PORT` | `spark.marklogic.client.port` | C | Port string parsed by Java Client; no connector default or bounds |
| `CLIENT_SSL_ENABLED` | `spark.marklogic.client.sslEnabled` | C | Case-insensitive raw `true` sets `client.sslProtocol=default`; absent does not force TLS; JVM trust defaults apply |
| `CLIENT_URI` | `spark.marklogic.client.uri` | C | Connection URI string; none; copied over `client.connectionString` when this key exists, even if both supplied; Javadoc anticipates future deprecation of this URI name |
| `CLIENT_USERNAME` | `spark.marklogic.client.username` | C | String; none; auth-dependent |
| `CLIENT_CONNECTION_STRING` | `spark.marklogic.client.connectionString` | C | Java Client connection string; none; Javadoc calls this the preferred future name over client.uri, but runtime URI precedence remains; no current @Deprecated annotation on either constant |
| `READ_OPTIC_QUERY` | `spark.marklogic.read.opticQuery` | D,O | Nonblank DSL string required for Optic reads; server parses it; non-fromView accessors use single-request planning |
| `READ_NUM_PARTITIONS` | `spark.marklogic.read.numPartitions` | O,F | Optic: long, default Spark `defaultMinPartitions()`, minimum1. Files: int, default min(Spark default parallelism,file count); <=0 becomes1 for nonempty input, capped at file count. Not the custom-code partition count |
| `READ_BATCH_SIZE` | `spark.marklogic.read.batchSize` | O,[DocumentContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentContext.java#L94),[CustomCodePartitionReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodePartitionReader.java#L47) | Optic long100000,min0 (0 disables bucket subdivision); document/triples int500,min1. Custom code long1,min1,**progress grouping only**, not eval request pagination; custom-schema return bypasses this counter. Explicit presence prevents Optic's automatic aggregate bucket merge |
| `READ_PUSH_DOWN_AGGREGATES` | `spark.marklogic.read.pushDownAggregates` | O | Enabled by default; only raw case-insensitive `false` disables; does not force unsupported aggregates to push down |
| `READ_OPTIC_PARAM_PREFIX` | `spark.marklogic.read.optic.param.<name>` | D,O | Experimental string defaults for Optic params; adds nullable schema columns and binds defaults unless filters bind them; none by default |
| `READ_OPTIC_PARAM_TYPE_PREFIX` | `spark.marklogic.read.optic.param.type.<name>` | D | Experimental Spark type-name string, default `string`; `DataType.fromJson` validates. This prefix also starts with the value prefix, so discovery includes `type.<name>` as an ordinary param name; see risks |
| `READ_SNAPSHOT` | `spark.marklogic.read.snapshot` | [DocumentContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentContext.java#L107),[UriBatcher](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/UriBatcher.java#L59) | Boolean,true; document URI enumeration timestamp, not a CDC setting or a verified concurrent-content snapshot guarantee |
| `READ_LOG_PROGRESS` | `spark.marklogic.read.logProgress` | D,[ReadProgressLogger](marklogic-spark-connector/src/main/java/com/marklogic/spark/ReadProgressLogger.java#L20) | Long0,min0;0 disables logs; MarkLogic read counts are JVM-local; Optic raises a positive interval to batch size when larger |

### Custom-code families

**E** =
[ServerEvaluationCallFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/ServerEvaluationCallFactory.java#L110).
All five selector variants are optional individually, but one is required for
the corresponding main custom read/write operation. Precedence is **invoke >
inline JavaScript > inline XQuery > JavaScript file > XQuery file**; alternatives
are not rejected as mutually exclusive. Module/code/file strings have no
defaults. File content is read using the process default charset; unreadable
files produce connector errors. Partition code is optional and runs on the
driver; reader, secondary-URI and writer code runs on executors. Server eval/
invoke privileges and deployed module paths are prerequisites.

Definitions: [read/partition families](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L25),
[secondary URI family](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L80),
[write family](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L193).

| Constant | Exact key | Consumer and contract |
| --- | --- | --- |
| `READ_INVOKE` | `spark.marklogic.read.invoke` | E + [CustomCodePartitionReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodePartitionReader.java#L31); server module path |
| `READ_JAVASCRIPT` | `spark.marklogic.read.javascript` | Same; inline JavaScript string |
| `READ_JAVASCRIPT_FILE` | `spark.marklogic.read.javascriptFile` | Same; executor-local JavaScript file path |
| `READ_XQUERY` | `spark.marklogic.read.xquery` | Same; inline XQuery string |
| `READ_XQUERY_FILE` | `spark.marklogic.read.xqueryFile` | Same; executor-local XQuery file path |
| `READ_VARS_PREFIX` | `spark.marklogic.read.vars.<name>` | Same; string external variables,default empty map; partition execution also binds reserved `PARTITION` |
| `READ_PARTITIONS_INVOKE` | `spark.marklogic.read.partitions.invoke` | E + [CustomCodeBatch](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeBatch.java#L17) / [CustomCodeMicroBatchStream](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeMicroBatchStream.java#L1); module yields partition values |
| `READ_PARTITIONS_JAVASCRIPT` | `spark.marklogic.read.partitions.javascript` | Same; inline driver-side partition JavaScript |
| `READ_PARTITIONS_JAVASCRIPT_FILE` | `spark.marklogic.read.partitions.javascriptFile` | Same; driver-local JavaScript file |
| `READ_PARTITIONS_XQUERY` | `spark.marklogic.read.partitions.xquery` | Same; inline driver-side partition XQuery |
| `READ_PARTITIONS_XQUERY_FILE` | `spark.marklogic.read.partitions.xqueryFile` | Same; driver-local XQuery file |
| `READ_PARTITIONS_VARS_PREFIX` | `spark.marklogic.read.partitions.vars.<name>` | Same; string variables,default empty map; separate from read variables |
| `READ_SECONDARY_URIS_INVOKE` | `spark.marklogic.read.secondaryUris.invoke` | E + [ForestReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReader.java#L1); optional module expanding primary URIs |
| `READ_SECONDARY_URIS_JAVASCRIPT` | `spark.marklogic.read.secondaryUris.javascript` | Same; inline JavaScript |
| `READ_SECONDARY_URIS_JAVASCRIPT_FILE` | `spark.marklogic.read.secondaryUris.javascriptFile` | Same; executor-local JavaScript file |
| `READ_SECONDARY_URIS_XQUERY` | `spark.marklogic.read.secondaryUris.xquery` | Same; inline XQuery |
| `READ_SECONDARY_URIS_XQUERY_FILE` | `spark.marklogic.read.secondaryUris.xqueryFile` | Same; executor-local XQuery file |
| `READ_SECONDARY_URIS_VARS_PREFIX` | `spark.marklogic.read.secondaryUris.vars.<name>` | Same; string variables,empty map; primary URI values are supplied separately by the reader |
| `WRITE_INVOKE` | `spark.marklogic.write.invoke` | E + [CustomCodeWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/customcode/CustomCodeWriter.java#L52); server module path |
| `WRITE_JAVASCRIPT` | `spark.marklogic.write.javascript` | Same; inline JavaScript |
| `WRITE_JAVASCRIPT_FILE` | `spark.marklogic.write.javascriptFile` | Same; executor-local JavaScript file |
| `WRITE_XQUERY` | `spark.marklogic.write.xquery` | Same; inline XQuery |
| `WRITE_XQUERY_FILE` | `spark.marklogic.write.xqueryFile` | Same; executor-local XQuery file |
| `WRITE_EXTERNAL_VARIABLE_NAME` | `spark.marklogic.write.externalVariableName` | CustomCodeWriter; string,default `URI`; binds one-string-column values or serialized custom-schema JSON to this variable |
| `WRITE_EXTERNAL_VARIABLE_DELIMITER` | `spark.marklogic.write.externalVariableDelimiter` | CustomCodeWriter; string,default comma; joins simple string rows when batched,not JSON object batches |
| `WRITE_VARS_PREFIX` | `spark.marklogic.write.vars.<name>` | E + CustomCodeWriter; string variables,default empty map; row-variable binding is additional |

### Document and triples reads

**Q** =
[DocumentContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentContext.java#L41)
and [SearchQueryBuilder](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/SearchQueryBuilder.java#L95);
**T** =
[OpticTriplesReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/OpticTriplesReader.java#L57).
Document search selector **presence**, including some empty strings, selects
document mode; triples routing checks nonblank selectors, excluding `options`
alone. No selector is individually mandatory. URI lists take precedence over
a raw query (with a warning), while string criteria can accompany either.
Collections, directory and named options are applied additionally. Definitions:
[document options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L62),
[triple options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L107).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `READ_DOCUMENTS_CATEGORIES` | `spark.marklogic.read.documents.categories` | Q,C,[DocumentRowBuilder](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentRowBuilder.java#L79) | Comma list; default content only; `content`, `metadata` (all metadata), or Java Client metadata enum categories; invalid categories throw; streamFiles suppresses content fetch |
| `READ_DOCUMENTS_COLLECTIONS` | `spark.marklogic.read.documents.collections` | Q | Comma list,none; empty raw value can still select document mode |
| `READ_DOCUMENTS_DIRECTORY` | `spark.marklogic.read.documents.directory` | Q | Directory string,none; forwarded,not normalized by connector |
| `READ_DOCUMENTS_FILTERED` | `spark.marklogic.read.documents.filtered` | [ForestReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReader.java#L79) | Boolean,false; controls filtered search |
| `READ_DOCUMENTS_OPTIONS` | `spark.marklogic.read.documents.options` | Q | Deployed search-options name,none; requires matching test/app resource on server |
| `READ_DOCUMENTS_PARTITIONS_PER_FOREST` | `spark.marklogic.read.documents.partitionsPerForest` | Q,[ForestPartitionPlanner](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestPartitionPlanner.java#L1) | Int4,min1; forest partitioning,not an overall partition count |
| `READ_DOCUMENTS_QUERY` | `spark.marklogic.read.documents.query` | Q | JSON/XML structured,serialized CTS or combined query string,none; starts-with-`{` detects JSON; server validates |
| `READ_DOCUMENTS_STRING_QUERY` | `spark.marklogic.read.documents.stringQuery` | Q | Search grammar string,none; can combine with URI/raw query |
| `READ_DOCUMENTS_TRANSFORM` | `spark.marklogic.read.documents.transform` | Q | REST response-transform name,none; deployed module required |
| `READ_DOCUMENTS_TRANSFORM_PARAMS` | `spark.marklogic.read.documents.transformParams` | Q | Delimited name/value string,none; even token count required; ignored without transform |
| `READ_DOCUMENTS_TRANSFORM_PARAMS_DELIMITER` | `spark.marklogic.read.documents.transformParamsDelimiter` | Q | Regex delimiter,comma; used with transform params |
| `READ_DOCUMENTS_URIS` | `spark.marklogic.read.documents.uris` | Q | Newline list,none; overrides raw query; comma is legal inside a URI |
| `READ_TRIPLES_GRAPHS` | `spark.marklogic.read.triples.graphs` | Q,T | Comma list,none; combined with collection selection and used for graph filtering |
| `READ_TRIPLES_COLLECTIONS` | `spark.marklogic.read.triples.collections` | Q,T | Comma list,none; graph collection names may be appended |
| `READ_TRIPLES_QUERY` | `spark.marklogic.read.triples.query` | Q,T | Raw JSON/XML search query,none; URI-list precedence as above |
| `READ_TRIPLES_STRING_QUERY` | `spark.marklogic.read.triples.stringQuery` | Q,T | Search grammar string,none |
| `READ_TRIPLES_URIS` | `spark.marklogic.read.triples.uris` | Q,T | Newline URI list,none |
| `READ_TRIPLES_DIRECTORY` | `spark.marklogic.read.triples.directory` | Q,T | Directory string,none |
| `READ_TRIPLES_OPTIONS` | `spark.marklogic.read.triples.options` | Q,T | Deployed options name,none; does not alone activate triples routing |
| `READ_TRIPLES_FILTERED` | `spark.marklogic.read.triples.filtered` | T | Boolean,false; filtered triple read |
| `READ_TRIPLES_BASE_IRI` | `spark.marklogic.read.triples.baseIri` | T | Optional base-IRI string supplied to Optic triple processing; none |

### File reads and deferred file IO

**F2** =
[FileContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileContext.java#L26)
and [FilePartitionReaderFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FilePartitionReaderFactory.java#L25);
**A2** =
[ArchiveFileReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/ArchiveFileReader.java#L47),
[MlcpArchiveFileReader](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MlcpArchiveFileReader.java#L34)
and DocumentRowBuilder; **XML** =
[AggregateXmlSplitter](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/AggregateXmlSplitter.java#L60).
File paths select this mode. Definitions:
[file options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L130),
[stream options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L470).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `READ_FILES_TYPE` | `spark.marklogic.read.files.type` | F2 | String; generic by default; case-insensitive `rdf`, `mlcp_archive`, `archive`, `json_lines`; unknown values fall through rather than fail enum validation |
| `READ_FILES_COMPRESSION` | `spark.marklogic.read.files.compression` | F2 | String,none; case-insensitive `zip`/`gzip`; other values do not enable either. Specialized reader/type selection comes first |
| `READ_FILES_ENCODING` | `spark.marklogic.read.files.encoding` | F2,XML,classifier | Charset name,none; validated by Charset. File readers use platform-default decoding where unspecified and may re-encode with platform default; classifier separately defaults UTF-8 |
| `READ_FILES_ABORT_ON_FAILURE` | `spark.marklogic.read.files.abortOnFailure` | F2/file readers | Boolean,true; false enables reader-specific recovery; malformed RDF can already have emitted partial rows |
| `READ_ARCHIVES_CATEGORIES` | `spark.marklogic.read.archives.categories` | A2 | Comma list,default all metadata; filters collections,permissions,quality,properties,metadataValues; lowercase conversion,unknown tokens silently select no matching category; does not filter content |
| `READ_ZIP_MAX_UNCOMPRESSED_ENTRY_BYTES` | `spark.marklogic.read.zip.maxUncompressedEntryBytes` | F2,[MaxBytesInputStream](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MaxBytesInputStream.java#L1) | Trimmed long,default0; <=0 unlimited,positive per-entry byte limit; parse errors explicit; not a non-ZIP or whole-job memory bound |
| `READ_ZIP_MAX_ENTRY_COUNT` | `spark.marklogic.read.zip.maxEntryCount` | F2/ZIP readers | Trimmed int,default0; <=0 unlimited. Directory entries skipped; Flux archive counts document pairs,MLCP counts raw entries |
| `READ_AGGREGATES_XML_ELEMENT` | `spark.marklogic.read.aggregates.xml.element` | F2,XML | Nonblank local element name activates aggregate XML unless a higher-priority type is selected; none by default |
| `READ_AGGREGATES_XML_NAMESPACE` | `spark.marklogic.read.aggregates.xml.namespace` | XML | Optional namespace string for aggregate element selection; none |
| `READ_AGGREGATES_XML_URI_ELEMENT` | `spark.marklogic.read.aggregates.xml.uriElement` | XML,[URI visitor](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/UriElementExtractingVisitor.java#L1) | Optional element name used for document URI extraction; no extraction by default |
| `READ_AGGREGATES_XML_URI_NAMESPACE` | `spark.marklogic.read.aggregates.xml.uriNamespace` | XML/URI visitor | Optional namespace for URI element; only useful with uriElement |
| `STREAM_FILES` | `spark.marklogic.streamFiles` | C,file readers,[DocumentRowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/document/DocumentRowConverter.java#L135),file iterators | Boolean,false; defers file/document content IO in supported paths; distinct from Structured Streaming and not proof of bounded memory |
| `STREAM_TRANSFORM_BINARY_EXTENSIONS` | `spark.marklogic.streamTransformBinaryExtensions` | [WriteContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteContext.java#L354),streaming PUT | Comma list,none; trims/lowercases/removes leading dot. Unset applies transform generally; set applies only to BINARY with matching URI extension. Requires streamFiles and a write transform |

### Core writes, metadata, serialization and callbacks

**W** =
[WriteContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteContext.java#L47);
**B** =
[WriteBatcherDataWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteBatcherDataWriter.java#L111);
**U** =
[StandardUriMaker](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/StandardUriMaker.java#L23)
or [SparkRowUriMaker](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/SparkRowUriMaker.java#L1);
**ROW** =
[ArbitraryRowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/ArbitraryRowConverter.java#L44);
**META** =
[DocBuilderFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/DocBuilderFactory.java#L33)
and [DocBuilder](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/DocBuilder.java#L1).
Definitions: [write options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L164),
[document type](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L412).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `WRITE_BATCH_SIZE` | `spark.marklogic.write.batchSize` | W,B,CustomCodeWriter | Int,min1;100 for document writes,1 for custom code; independent of pipeline/embedder/classifier batches |
| `WRITE_THREAD_COUNT` | `spark.marklogic.write.threadCount` | W | Int4,min1; divided with ceiling across batch partitions; not a hard global maximum |
| `WRITE_THREAD_COUNT_PER_PARTITION` | `spark.marklogic.write.threadCountPerPartition` | W | Int0 sentinel,min1 otherwise;positive overrides calculated thread count |
| `WRITE_ABORT_ON_FAILURE` | `spark.marklogic.write.abortOnFailure` | C,B,CustomCodeWriter | True by default; only raw case-insensitive `false` disables. No rollback; stream PUT/filter failures have different propagation paths |
| `WRITE_LISTENER_CLASS_NAME` | `spark.marklogic.write.listener.className` | W,[WriteListener](marklogic-spark-connector/src/main/java/com/marklogic/spark/api/WriteListener.java#L1) | Optional class name; must implement WriteListener and have Map constructor; reflection/type errors explicit |
| `WRITE_LISTENER_PARAM_PREFIX` | `spark.marklogic.write.listener.param.<name>` | W | String map,empty; suffixes passed to listener constructor; requires listener class |
| `WRITE_LISTENER_MAX_FAILED_DOCUMENTS` | `spark.marklogic.write.listener.maxFailedDocuments` | W,B | Int0,min0; retained failed-document summaries cap,0 retains none; not a cap on actual failures |
| `WRITE_LOG_PROGRESS` | `spark.marklogic.write.logProgress` | D,[WriteProgressLogger](marklogic-spark-connector/src/main/java/com/marklogic/spark/WriteProgressLogger.java#L21) | Long0,min0; count interval,JVM-local; zero initialization does not clear a previously active static logger |
| `WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS` | `spark.marklogic.write.archivePathForFailedDocuments` | B | Optional output path for failed documents under recovery; Hadoop/filesystem permissions required; not transaction rollback |
| `WRITE_COLLECTIONS` | `spark.marklogic.write.collections` | W,META | Comma list,none; explicit metadata category override,replaces source collections rather than merging |
| `WRITE_PERMISSIONS` | `spark.marklogic.write.permissions` | W,META,Java Client | Role/capability comma pairs,none; Java Client validates capabilities; explicit category override; source/user defaults otherwise |
| `WRITE_JSON_ROOT_NAME` | `spark.marklogic.write.jsonRootName` | W,ROW | Optional wrapper field for arbitrary-row JSON; no wrapper by default; see conditional conflict check below |
| `WRITE_METADATA_VALUES_PREFIX` | `spark.marklogic.write.metadataValues.<name>` | W,META | String map,empty; metadata-value category override,not per-key source merge |
| `WRITE_DOCUMENT_PROPERTIES_PREFIX` | `spark.marklogic.write.documentProperties.<name>` | W,META | String-valued document properties,empty; property category override |
| `WRITE_TEMPORAL_COLLECTION` | `spark.marklogic.write.temporalCollection` | W,B | Optional preconfigured temporal collection; requires server axes/collection/indexes |
| `WRITE_URI_PREFIX` | `spark.marklogic.write.uriPrefix` | W,U | Raw string,none; prepended after replacements; ignored with URI template |
| `WRITE_URI_REPLACE` | `spark.marklogic.write.uriReplace` | W,U | Regex/replacement comma pairs,none; even count and single-quoted replacement required; Java regex errors propagate; ignored with template |
| `WRITE_URI_SUFFIX` | `spark.marklogic.write.uriSuffix` | W,U | Optional raw string; default `.json`/`.xml` for arbitrary rows according to XML root,none for file/document/RDF rows; ignored with template |
| `WRITE_URI_TEMPLATE` | `spark.marklogic.write.uriTemplate` | W,U,row converters | Optional template using row/content JSON values; overrides prefix/suffix/replace with warnings; unresolved fields fail unless warning option enabled |
| `WRITE_URI_TEMPLATE_WARN_ON_MISSING_FIELD` | `spark.marklogic.write.uriTemplate.warnOnMissingField` | W,U | Boolean,false;true warns and creates UNRESOLVED/UUID placeholders; requires template |
| `WRITE_TRANSFORM_NAME` | `spark.marklogic.write.transform` | W,B | Optional deployed REST transform name; used for normal,retry and eligible streaming writes |
| `WRITE_TRANSFORM_PARAMS` | `spark.marklogic.write.transformParams` | W | Optional delimiter-separated name/value string; even token count required; requires transform |
| `WRITE_TRANSFORM_PARAMS_DELIMITER` | `spark.marklogic.write.transformParamsDelimiter` | W | Regex delimiter,comma; requires transform params |
| `WRITE_XML_ROOT_NAME` | `spark.marklogic.write.xmlRootName` | W,ROW | Optional root name selecting XML for arbitrary rows; unset leaves JSON; see conflict caveat |
| `WRITE_XML_NAMESPACE` | `spark.marklogic.write.xmlNamespace` | ROW | Optional namespace string; no namespace by default; requires XML row conversion |
| `WRITE_JSON_SERIALIZATION_OPTION_PREFIX` | `spark.marklogic.write.json.<name>` | [JsonRowSerializer](marklogic-spark-connector/src/main/java/com/marklogic/spark/JsonRowSerializer.java#L58) | Suffix-stripped Spark JSONOptions; connector defaults `ignoreNullFields=false`; remaining types/defaults delegated to Spark |
| `WRITE_PIPELINE_BATCH_SIZE` | `spark.marklogic.write.pipeline.batchSize` | B | Int1,min1; document-input enrichment batch,not server write batch |
| `WRITE_DOCUMENT_TYPE` | `spark.marklogic.write.documentType` | W,file/document row converters | Java Client Format name,case-insensitive;none preserves inferred/source format. Enum conversion validates; BINARY is accepted although error prose only lists JSON/XML/TEXT |

**Conflict caveat:** JSON/XML root names are rejected together only while W
derives the default URI suffix for arbitrary rows. A template or explicit suffix
bypasses that check; ROW then gives JSON wrapping precedence. This is the
implemented condition, not a recommendation to combine both. URI templates
also apply to JSON content in binaryFile/document/archive rows, beyond older
comments that describe only arbitrary rows.

### Extraction, splitting and chunk sidecars

**P** =
[DocumentPipelineFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipelineFactory.java#L31);
**S** =
[Langchain4jFactory](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/Langchain4jFactory.java#L33)
and [DocumentSplitterFactory](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/splitter/DocumentSplitterFactory.java#L40);
**K** =
[ChunkAssemblerFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/ChunkAssemblerFactory.java#L13),
[ChunkConfig](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/ChunkConfig.java#L44),
[DefaultChunkAssembler](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/DefaultChunkAssembler.java#L24)
and JSON/XML chunk producers.

Selector precedence is XPath > presence of JSON pointers (including empty) >
text=true. Splitter algorithm precedence is custom class > regex > recursive.
Tuning settings alone do not select text. NUA processing bypasses these standard
extractor/splitter/embedder factories. Definitions:
[extraction/splitter options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L252).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `WRITE_EXTRACTED_TEXT` | `spark.marklogic.write.extractedText` | P,[TikaTextExtractor](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/extraction/TikaTextExtractor.java#L1) | Boolean,false; enables extraction; appropriate Tika parsers must be supplied |
| `WRITE_EXTRACTED_TEXT_DOCUMENT_TYPE` | `spark.marklogic.write.extractedText.documentType` | W,META | String,json;case-insensitive xml selects XML,other nonblank values select JSON rather than fail |
| `WRITE_EXTRACTED_TEXT_COLLECTIONS` | `spark.marklogic.write.extractedText.collections` | W,META | Optional comma list for extracted-text metadata |
| `WRITE_EXTRACTED_TEXT_PERMISSIONS` | `spark.marklogic.write.extractedText.permissions` | W,META | Role/capability pairs;default explicit write.permissions;Java Client validates |
| `WRITE_EXTRACTED_TEXT_DROP_SOURCE` | `spark.marklogic.write.extractedText.dropSource` | W,META | Boolean,false;drop original when emitting extracted-text output |
| `WRITE_SPLITTER_PREFIX` | `spark.marklogic.write.splitter.` | P | Routing prefix,not a standalone value;presence of a matching key requests splitter factory consideration |
| `WRITE_SPLITTER_XPATH` | `spark.marklogic.write.splitter.xpath` | S,DOMTextSelector | Optional nonblank XPath;compiled/evaluated against XML;namespace prefixes via xpath.<prefix> |
| `WRITE_SPLITTER_JSON_POINTERS` | `spark.marklogic.write.splitter.jsonPointers` | S,JsonPointerTextSelector | Newline JSON Pointer list;none;explicit empty string selects root;pointer compilation validates |
| `WRITE_SPLITTER_TEXT` | `spark.marklogic.write.splitter.text` | S,AllTextSelector | Boolean,false;selects all text unless a higher-priority selector exists |
| `WRITE_SPLITTER_MAX_CHUNK_SIZE` | `spark.marklogic.write.splitter.maxChunkSize` | S | Int1000,parsed min0;character-based size;LangChain4j additionally enforces valid splitter sizes |
| `WRITE_SPLITTER_MAX_OVERLAP_SIZE` | `spark.marklogic.write.splitter.maxOverlapSize` | S | Int0,min0;LangChain4j validates relation to chunk size |
| `WRITE_SPLITTER_REGEX` | `spark.marklogic.write.splitter.regex` | S | Optional regex;trial split immediately detects invalid pattern;otherwise recursive splitting |
| `WRITE_SPLITTER_JOIN_DELIMITER` | `spark.marklogic.splitter.joinDelimiter` | S | String,one space;regex splitter join delimiter. **Actual legacy key omits `write`**;blank is defaulted by string getter |
| `WRITE_SPLITTER_CUSTOM_CLASS` | `spark.marklogic.write.splitter.customClass` | S | Optional LangChain4j DocumentSplitter class;Map constructor required;reflection/type failures wrapped |
| `WRITE_SPLITTER_CUSTOM_CLASS_OPTION_PREFIX` | `spark.marklogic.write.splitter.customClass.option.<name>` | S | Suffix-stripped,trimmed string map,empty;custom class owns option validation |
| `WRITE_SPLITTER_SIDECAR_MAX_CHUNKS` | `spark.marklogic.write.splitter.sidecar.maxChunks` | K | Int1,min0;0 embeds all chunks in source JSON/XML,or one sidecar for non-JSON/XML |
| `WRITE_SPLITTER_SIDECAR_DOCUMENT_TYPE` | `spark.marklogic.write.splitter.sidecar.documentType` | K | Optional string;source JSON/XML format normally inherited,other sources defaultJSON;xml selects XML,other explicit values JSON. In-source mode preserves source format |
| `WRITE_SPLITTER_SIDECAR_COLLECTIONS` | `spark.marklogic.write.splitter.sidecar.collections` | K | Optional comma list;does not automatically copy source/write collections |
| `WRITE_SPLITTER_SIDECAR_PERMISSIONS` | `spark.marklogic.write.splitter.sidecar.permissions` | K | Role/capability pairs;inherits explicit write.permissions when unset,not arbitrary source metadata |
| `WRITE_SPLITTER_SIDECAR_ROOT_NAME` | `spark.marklogic.write.splitter.sidecar.rootName` | K,JSON/XML producers | Optional wrapper/root name;JSON sidecar unwrapped by default,XML root defaults `root` |
| `WRITE_SPLITTER_SIDECAR_URI_PREFIX` | `spark.marklogic.write.splitter.sidecar.uriPrefix` | K,[AbstractChunkDocumentProducer](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/AbstractChunkDocumentProducer.java#L70) | Optional string;setting prefix or suffix changes default source-URI-derived chunk names to UUID-based names |
| `WRITE_SPLITTER_SIDECAR_URI_SUFFIX` | `spark.marklogic.write.splitter.sidecar.uriSuffix` | K,AbstractChunkDocumentProducer | Optional string;same interaction. Without both overrides,URI is sourceURI-chunks-N.json/xml |
| `WRITE_SPLITTER_SIDECAR_XML_NAMESPACE` | `spark.marklogic.write.splitter.sidecar.xmlNamespace` | K | String,default `http://marklogic.com/appservices/model`;explicit empty string means no namespace |
| `XPATH_NAMESPACE_PREFIX` | `spark.marklogic.xpath.<prefix>` | [NamespaceContextFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/dom/NamespaceContextFactory.java#L1),S,embedding,incremental filter | Prefix-to-namespace string map,empty;shared namespace registration,not separate per-feature configuration |

### Embedding and classification

**M** = S +
[ChunkSelectorFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/ChunkSelectorFactory.java#L1),
[JsonChunk](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/JsonChunk.java#L18),
[XmlChunkConfig](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/XmlChunkConfig.java#L26)
and [EmbeddingGenerator](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/embedding/EmbeddingGenerator.java#L1).
**H** =
[TextClassifierFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TextClassifierFactory.java#L22)
and [ConfigHelper](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/ConfigHelper.java#L29).

A model function is needed to produce embeddings. Without a splitter, an
explicit chunk selector is required even though selector helper classes have
internal fallback paths. A non-null JSON pointer (including empty) wins over
XPath if both are configured. Chunk objects must contain usable text; vector output
count/dimension behavior ultimately depends on the supplied model. A classifier
host (or internal mock response) activates classification; an API key is
optional and enables token generation, not required for every classifier.
Definitions: [embedding](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L491),
[classification](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L603).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `WRITE_EMBEDDER_PREFIX` | `spark.marklogic.write.embedder.` | P | Factory-detection prefix,not a standalone value;modelFunction.className still needed |
| `WRITE_EMBEDDER_PROMPT` | `spark.marklogic.write.embedder.prompt` | M | Optional prompt string;whitespace deliberately preserved |
| `WRITE_EMBEDDER_MODEL_FUNCTION_CLASS_NAME` | `spark.marklogic.write.embedder.modelFunction.className` | M | Class name;none;required for standard embedding. Must be no-arg java.util.function.Function returning EmbeddingModel from Map;context-classloader fallback;reflection/return failures explicit |
| `WRITE_EMBEDDER_MODEL_FUNCTION_OPTION_PREFIX` | `spark.marklogic.write.embedder.modelFunction.option.<name>` | M | Raw suffix-stripped string map,empty;custom factory owns model/API-key/etc. validation |
| `WRITE_EMBEDDER_CHUNKS_JSON_POINTER` | `spark.marklogic.write.embedder.chunks.jsonPointer` | M,JsonChunkSelector | Optional JSON Pointer;key presence selects JSON chunks;empty selects root. Helper default `/chunks` is not automatic factory activation |
| `WRITE_EMBEDDER_TEXT_JSON_POINTER` | `spark.marklogic.write.embedder.text.jsonPointer` | M,JsonChunk | JSON Pointer relative to chunk,default `/text`;shared string getter defaults blanks |
| `WRITE_EMBEDDER_CHUNKS_XPATH` | `spark.marklogic.write.embedder.chunks.xpath` | M,DOMChunkSelector | Optional nonblank XPath selecting elements;required for XML selection without splitter;helper fallback `/node()/chunks` does not bypass factory requirement |
| `WRITE_EMBEDDER_TEXT_XPATH` | `spark.marklogic.write.embedder.text.xpath` | M,XmlChunkConfig | XPath relative to chunk;default `node()[local-name(.) = 'text']`;namespace map shared |
| `WRITE_EMBEDDER_EMBEDDING_NAME` | `spark.marklogic.write.embedder.embedding.name` | M,K | String;JSON `_vector`,XML `vector`;also applies to newly split chunks |
| `WRITE_EMBEDDER_EMBEDDING_NAMESPACE` | `spark.marklogic.write.embedder.embedding.namespace` | M,K | XML namespace,default `http://marklogic.com/vector`;explicit empty removes namespace |
| `WRITE_EMBEDDER_BATCH_SIZE` | `spark.marklogic.write.embedder.batchSize` | M | Int1,min1;model request grouping,not pipeline/server batch size |
| `WRITE_EMBEDDER_BASE64_ENCODE` | `spark.marklogic.write.embedder.base64Encode` | M,K | Boolean,false;base64 instead of numeric vectors;key's capital E is significant |
| `WRITE_CLASSIFIER_HOST` | `spark.marklogic.write.classifier.host` | H | Optional host;nonblank activates remote classifier |
| `WRITE_CLASSIFIER_HTTP` | `spark.marklogic.write.classifier.http` | H | String boolean,false;case-insensitive true selects HTTP,otherwise HTTPS |
| `WRITE_CLASSIFIER_PORT` | `spark.marklogic.write.classifier.port` | H | Int443,min0;HTTP does not automatically switch this to80 |
| `WRITE_CLASSIFIER_PATH` | `spark.marklogic.write.classifier.path` | H | String `/`;normalized to leading slash |
| `WRITE_CLASSIFIER_TOKEN_PATH` | `spark.marklogic.write.classifier.tokenPath` | H | String `/token`;normalized to leading slash;used with API key |
| `WRITE_CLASSIFIER_APIKEY` | `spark.marklogic.write.classifier.apikey` | H,TokenGenerator | Optional secret;enables bearer-token supplier and one401 refresh/retry |
| `WRITE_CLASSIFIER_BATCH_SIZE` | `spark.marklogic.write.classifier.batchSize` | H,SemaphoreTextClassifier | Int20,min1;classifier request grouping |
| `WRITE_CLASSIFIER_SOCKET_TIMEOUT` | `spark.marklogic.write.classifier.socketTimeout` | H | Int seconds,-1 sentinel preserves library default;otherwise min1,converted to milliseconds;0 rejected |
| `WRITE_CLASSIFIER_CONNECTION_TIMEOUT` | `spark.marklogic.write.classifier.connectionTimeout` | H | Int seconds,-1 sentinel;otherwise min1;0 rejected |
| `WRITE_CLASSIFIER_OPTION_PREFIX` | `spark.marklogic.write.classifier.option.<name>` | H | Trimmed suffix-stripped string map,empty;additional classifier request parameters,validation delegated |

### NUA processing, incremental writes and RDF graph writes

**N** = P +
[DefaultNuaClient](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/DefaultNuaClient.java#L1).
**I** = W + Java Client `IncrementalWriteFilter`;
**R** =
[RdfRowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/RdfRowConverter.java#L39)
and [GraphWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/GraphWriter.java#L1).
Definitions: [NUA](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L574),
[incremental](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L674),
[RDF graphs](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L407).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `WRITE_NUCLIA_PREFIX` | `spark.marklogic.write.nuclia.` | Options declarations | **Private naming prefix**,not a public activation option |
| `WRITE_NUCLIA_NUA_KEY` | `spark.marklogic.write.nuclia.nuaKey` | N | Secret string,none;nonblank selects alternate NUA pipeline. API URL/timeout alone do not activate it despite broader Javadoc wording |
| `WRITE_NUCLIA_API_URL` | `spark.marklogic.write.nuclia.apiUrl` | N | URL,default `https://aws-us-east-2-1.rag.progress.cloud/api/v1`;requires active NUA client |
| `WRITE_NUCLIA_TIMEOUT` | `spark.marklogic.write.nuclia.timeout` | N | Int120,min1;polling timeout setting,not a strict end-to-end deadline;lower-level builder documentation differs;mock bypasses real-client parsing |
| `WRITE_INCREMENTAL` | `spark.marklogic.write.incremental` | I | Boolean,false;installs WriteBatcher filter;stable URIs and compatible indexed hash data required. Deferred per-document PUT does not use this filter |
| `WRITE_INCREMENTAL_SCHEMA` | `spark.marklogic.write.incremental.schema` | I | Optional Optic schema name;paired view/index contract delegated to Java Client |
| `WRITE_INCREMENTAL_VIEW` | `spark.marklogic.write.incremental.view` | I | Optional Optic view name;requires intended schema/view/hash column setup |
| `WRITE_INCREMENTAL_HASH_KEY_NAME` | `spark.marklogic.write.incremental.hashKeyName` | I | Optional string passed to builder;documented/library default `incrementalWriteHash`,also hash-column name for view mode;matching unsignedLong range index required for metadata mode |
| `WRITE_INCREMENTAL_TIMESTAMP_KEY_NAME` | `spark.marklogic.write.incremental.timestampKeyName` | I | Optional metadata timestamp key;no default |
| `WRITE_INCREMENTAL_CANONICALIZE_JSON` | `spark.marklogic.write.incremental.canonicalizeJson` | I | Boolean,true;Java Client canonicalizes before hashing |
| `WRITE_INCREMENTAL_JSON_EXCLUSIONS` | `spark.marklogic.write.incremental.jsonExclusions` | I | Newline JSON Pointer list,none;validation/hash semantics delegated |
| `WRITE_INCREMENTAL_XML_EXCLUSIONS` | `spark.marklogic.write.incremental.xmlExclusions` | I | Newline XPath list,none;shared xpath namespace map;validation delegated |
| `WRITE_LOG_SKIPPED_DOCUMENTS` | `spark.marklogic.write.logSkippedDocuments` | D,WriteProgressLogger,I | Long0,min0;JVM-local skipped-count interval;separate from success logging |
| `WRITE_GRAPH` | `spark.marklogic.write.graph` | R | Optional default graph for rows without graph;otherwise MarkLogic default graph;mutually exclusive with graphOverride |
| `WRITE_GRAPH_OVERRIDE` | `spark.marklogic.write.graphOverride` | R | Optional graph replacing every row graph;mutually exclusive with graph;graph docs created at driver commit |

### File export and literal/delegated settings

**Z** =
[DocumentFileWriterFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriterFactory.java#L31),
[ContentWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ContentWriter.java#L125),
[ZipFileWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ZipFileWriter.java#L95)
and [RdfFileWriter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/RdfFileWriter.java#L53).
A write path plus a document/triple schema selects file export; it is batch-only.
Definitions: [file export options](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java#L415).

| Constant | Exact key | Consumer | Type, default, validation and dependencies |
| --- | --- | --- | --- |
| `WRITE_FILES_COMPRESSION` | `spark.marklogic.write.files.compression` | Z | None by default. Documents:nonempty raw zip(case-insensitive) selects ZIP,**any other nonempty value selects GZIP**. RDF:only exact lowercase gzip allowed;other nonblank values throw |
| `WRITE_FILES_PRETTY_PRINT` | `spark.marklogic.write.files.prettyPrint` | Z | Boolean,false;formats JSON/XML,not arbitrary binaries |
| `WRITE_FILES_ENCODING` | `spark.marklogic.write.files.encoding` | Z | Charset name,none;validated. Unset preserves raw bytes where possible;rendered XML defaultsUTF-8;some String/metadata paths use JVM default charset |
| `WRITE_FILES_ZIP_WARN_THRESHOLD` | `spark.marklogic.write.files.zip.warnThreshold` | Z | Int500000,min0;0 disables;counts ZIP entries including separate content/metadata entries,not documents |
| `WRITE_RDF_FILES_FORMAT` | `spark.marklogic.write.files.rdf.format` | Z | String,defaultTTL;trig,nt/ntriples,nq/nquads,trix,rdfthrift,rdfproto recognized case-insensitively;unknown values also fall backTTL |
| `WRITE_RDF_FILES_GRAPH` | `spark.marklogic.write.files.rdf.graph` | Z | Optional graph override for exported quads;warned/ignored by formats without graph support |
| `WRITE_FILES_LISTENER_CLASS_NAME` | `spark.marklogic.write.files.listener.className` | Z,[FileWriteListener](marklogic-spark-connector/src/main/java/com/marklogic/spark/api/FileWriteListener.java#L1) | Optional class implementing FileWriteListener with Map constructor;ZIP-only,not generic/GZIP/RDF |
| `WRITE_FILES_LISTENER_PARAM_PREFIX` | `spark.marklogic.write.files.listener.param.<name>` | Z | String map,empty;suffixes passed to listener;requires listener class |
| `WRITE_FILES_LISTENER_PROGRESS_INTERVAL` | `spark.marklogic.write.files.listener.progressInterval` | Z | Int0,min0;URI/document count interval;0 final-only. Commit always sends final count,possibly repeating exact interval boundary;callback failures propagate |

Additional consumed settings, **outside Options.java**:

| Key/family | Actual consumer, type/default and limitations |
| --- | --- |
| `spark.marklogic.client.connectionTimeout` | C;long seconds,-1 preserves defaults,min-1;0 means no timeout in OkHttp;also incorrectly configures read timeout |
| `spark.marklogic.client.callTimeout` | C;long seconds,-1 preserves defaults,min-1;0 disables timeout |
| `spark.marklogic.client.writeTimeout` | C;same numeric contract,write timeout |
| `spark.marklogic.client.readTimeout` | Intended setting but **not independently consumed** by C's configurator;connectionTimeout is read instead |
| `spark.marklogic.client.sslProtocol` | C/Java Client;no connector default unless sslEnabled=true sets `default`;other SSL/auth/client settings are delegated via `spark.` + Java Client property name |
| `spark.marklogic.testing.mockClassifierResponse` | Internal H hook;optional classifier XML response string,activates mock even without host;not a documented production API |
| `spark.marklogic.testing.mockNuaClientResponse` | Internal P hook;optional JSON response string;preempts real NUA client;not a networking test |
| `path`, `paths` | D and Spark file table;required for file mode;path wins if both exist;paths uses connector's simple Spark-list string parser,not a general JSON parser |
| Spark/Hadoop file options | [MarkLogicFileTable](marklogic-spark-connector/src/main/java/com/marklogic/spark/MarkLogicFileTable.java#L1) forwards options to Spark file-index machinery;file glob/recursive/date selection and Hadoop credentials are external contracts,not redefined defaults here |
| `spark.redaction.regex` | [RedactionUtil](marklogic-spark-connector/src/main/java/com/marklogic/spark/RedactionUtil.java#L13);option then active-session lookup;connector warns but does not set redaction. Recommended pattern covers password/apikey/connectionstring/secret/token hints,not all secret-bearing aliases |
| `spark.sql.session.timeZone` | Spark session/JSONOptions behavior;tests defaultUTC;not a connector-prefixed option |

Message-bundle keys such as `spark.marklogic.read.noOpticQuery` are **messages,
not input settings**. Unknown connector-looking options are not globally
rejected; a setting can be ignored because routing/factory activation never
reaches its consumer. Connection aliases and custom API/model option maps can
contain secrets: supply them through approved private configuration, not
notebooks/logs committed to source control.

## 8. Test suite guide

Discovered test roots contain 147 Java files, one Python program and 99
resources. Static review is not a passing test run or a coverage measurement.
All test source files have been reviewed, including helpers and manual programs.
All51 text resources have been reviewed;48 binary/compressed resources received
metadata-only inspection, as detailed in the inventory.

### Infrastructure and isolation

`AbstractIntegrationTest` extends Spring-backed `AbstractSpringMarkLogicTest`.
Admin-like `DatabaseClient` operations use `TestConfig`; connector calls use
the deployed test identity. Secrets/connection URI values are deliberately
omitted here. `newSparkSession` uses `local[*]`, defaults timezone UTC, and
`@AfterEach` closes it. Cleanup deletes every document outside the `test-config`
collection, so this must only run against the disposable test database
([AbstractIntegrationTest:40](marklogic-spark-connector/src/test/java/com/marklogic/spark/AbstractIntegrationTest.java#L40)).

`TestConfig` loads test-app properties and optional local overrides. The actual
test REST port is **8116 by default**, through Caddy, overridden by JVM
`mlRestPort`, then environment `ML_REST_PORT`; this differs from the direct
8016 port emphasized in CONTRIBUTING
([TestConfig:18](marklogic-spark-connector/src/test/java/com/marklogic/spark/TestConfig.java#L18)).

`assertThrowsConnectorException` unwraps Spark exceptions, checks connector
exception type and validates detected sensitive option values against the
recommended redaction pattern. This is assertion logic, not evidence that all
possible credential aliases are covered
([AbstractIntegrationTest:158](marklogic-spark-connector/src/test/java/com/marklogic/spark/AbstractIntegrationTest.java#L158)).

**Important test-result caveat:** the inherited
`IOExceptionTestExecutionListener` rethrows assertion failures but suppresses
other failures with an IOException in the cause chain (except
NotSerializableException), logs an error and sleeps one second. Its comment
attributes these to intermittent Docker/MarkLogic connection issues; that is
documented test handling, not independently measured flakiness. A green result
under that handler is weaker than an unsuppressed integration test
([IOExceptionTestExecutionListener:19](marklogic-spark-connector/src/test/java/com/marklogic/spark/IOExceptionTestExecutionListener.java#L19)).

`RequiresMarkLogic11OrLower` enables versions <=11 and disables >=12.
Other version gates are provided by marklogic-junit5 and are recorded at
their consuming tests
([RequiresMarkLogic11OrLower:12](marklogic-spark-connector/src/test/java/com/marklogic/spark/RequiresMarkLogic11OrLower.java#L12)).
Java/Python submission programs display Authors rows but contain no assertions.

**Pushdown evidence caveat:** `AbstractPushDownTest` records actual
server-returned rows, but its row-count assertion helpers deliberately do
nothing on Spark 3.5 and 4.x because of observed duplicate scan creation.
Consequently, under the current Spark 4.2 build, those helpers do **not** prove
reduced server traffic; DataFrame value assertions and plan-unit assertions
remain distinct evidence
([AbstractPushDownTest:40](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/AbstractPushDownTest.java#L40)).

### Selecting tests safely (recommended, not run)

There is one Gradle `test` task, not separate unit/integration source sets.
Select known classes rather than assuming a package contains only unit tests.
For example, `ContextSupportTest` connects to MarkLogic even though some methods
look like configuration tests.

Pure partition arithmetic, with no server:

```sh
./gradlew :marklogic-spark-connector:test \
  --tests 'com.marklogic.spark.reader.optic.CalculatePartitionsTest' \
  --tests 'com.marklogic.spark.reader.file.MakeFilePartitionsTest'
```

Basic read/write integration, **only after approved test-app deployment**:

```sh
./gradlew :marklogic-spark-connector:test \
  --tests 'com.marklogic.spark.reader.optic.ReadRowsTest' \
  --tests 'com.marklogic.spark.reader.document.ReadDocumentRowsTest' \
  --tests 'com.marklogic.spark.writer.WriteRowsTest'
```

Use the feature table to select a narrower regression set for an actual
change. Compilation still needs the declared dependencies/JDK and test JVM
exports. Integration needs MarkLogic, test content/modules/TDEs, and the
appropriate Caddy/direct-port configuration. Local file tests also depend on
Spark/Hadoop and temporary directories; embedding tests may load native model
libraries even when fixed-vector responses are selected. No installation,
deployment or test command above was executed during this analysis.

### Conditional, disabled and weak-evidence cases

| Condition/case | Effect on interpreting results |
| --- | --- |
| [ReadRowsWithInferredSchemaTest:34](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithInferredSchemaTest.java#L34) | One allTypes test uses RequiresMarkLogic12;the fixture/template contract differs across server generations |
| [JSON embeddings](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsToJsonTest.java#L31) and [XML embeddings](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsToXmlTest.java#L26) | Three methods in each use RequiresMarkLogic12 and assert four typed384D vector rows;not vector-search relevance |
| [RequiresMarkLogic11OrLower](marklogic-spark-connector/src/test/java/com/marklogic/spark/RequiresMarkLogic11OrLower.java#L10) | Helper exists, but no consuming test reference was found in the reviewed test Java tree |
| [GroupByDuplicateColumnNamesTest:68](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/GroupByDuplicateColumnNamesTest.java#L68) | One derived-column aggregation test unconditionally @Disabled with Spark4 explanation;another alias test explicitly expects known-bug zero IDs |
| [SplitXmlDocumentTest:61](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/SplitXmlDocumentTest.java#L61) | XPath2case disabled because Saxon TransformerFactory interferes with StAX aggregate parsing |
| [ClassifyAdHocTest:14](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/ClassifyAdHocTest.java#L14) | Enabled by SEMAPHORE_API_KEY not starting with changeme;uses live endpoint environment;only source collection membership asserted |
| [NucliaAdHocTest:17](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/nuclia/NucliaAdHocTest.java#L17) | NUCLIA_NUA_KEY presence/match `.*` enables live processing;no assertions. Do not accidentally enable this in a supposedly offline suite |
| [TestEmbeddingModel](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/TestEmbeddingModel.java#L1) | Static native MiniLM initialization is not avoided merely by selecting fixed-vector behavior |
| Manual Java/Python/notebook/example programs | Print/display/write data but do not assert correctness;not automated coverage |

Additional assertion limitations are recorded beside each file: document limit
checks only a loose upper bound; snapshot=false is smoke coverage; archive
metadata-values helper pretty-prints without asserting; some XML negatives use
obsolete/unqualified element names; one classifier-disabled case configures no
classifier at all; file URI and graph-permission loops repeat an assertion
instead of covering every intended item. Serialization tests often establish
object/factory construction, not distributed execution. Progress tests that
end in `assertTrue(true)` do not establish precise logging behavior.

## 9. MarkLogic test-app resources

All79 resources are accounted for below:78 text/configuration files reviewed
(literal password values withheld from the three user definitions), and one
DOCX inspected as metadata only.

- **Isolation:** seed collection rules put data in `test-config`, which the
  integration cleanup preserves. Default seed permissions allow the connector
  role to read and only admin to update. Tests normally write separate data.
  The archive-encoding test is an explicit exception that adds seed metadata
  through its administrative client
  ([seed rules](test-app/src/main/ml-data/collections.properties#L1),
  [permissions](test-app/src/main/ml-data/permissions.properties#L1),
  [encoding setup](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteArchiveWithEncodingTest.java#L75)).
- **Indexes:** content DB configuration enables trailing-wildcard searches,
  CitationID integer range indexing, and unsignedLong metadata-field range
  indexes for `incrementalWriteHash` and `customWriteHash`. Changing hash names
  in integration tests may require matching database configuration, not just
  connector options
  ([content database](test-app/src/main/ml-config/databases/content-database.json#L1)).
- **Optic fixtures:** `Medical.Authors` extracts9columns from15author documents;
  CitationID groups have sizes4/4/4/1/2 and LuckyNumber covers1-15. Nullable
  binary/boolean/interval values support typed and null tests. `Medical.NoAuthors`
  deliberately matches nothing. `sparkTest.allTypes` contains36columns with
  sparse and invalid-value inputs
  ([Authors TDE](test-app/src/main/ml-schemas/tde/authors.json#L1),
  [NoAuthors](test-app/src/main/ml-schemas/tde/no-authors.json#L1),
  [allTypes](test-app/src/main/ml-schemas/tde/allTypes.json#L1)).
- **Vectors:** three ML12-only templates expose `example.json_chunks`,
  `example.xml_chunks`, and `example.namespaced_xml_chunks`; vectors have
  dimension384, matching native MiniLM tests. These are typed vector extraction/
  query assertions, not a similarity-quality benchmark
  ([JSON vector TDE](test-app/src/main/ml-schemas-12/tde/json-vector-chunks.json#L1)).
- **Temporal/security:** valid/system axes and a bitemporal collection support
  temporal write tests. The test role intentionally has REST read/write,
  eval/invoke and URI/collection privileges; it is a test role, not a
  least-privilege production recommendation. A read-only identity tests write
  failures; another identity contains a symbol to test URI decoding
  ([role](test-app/src/main/ml-config/security/roles/spark-user-role.json#L1),
  [temporal collection](test-app/src/main/ml-config/temporal/collections/temporal-collection.json#L1)).
- **Modules:** fixed result/partition modules support eval/invoke paths;
  processing modules consume scalar/string-list/JSON-object/array variables.
  Secondary-URI lookup uses the CitationID range index and excludes input URIs.
  REST transforms expose parameter forwarding, deliberate errors, basic JSON
  conversion and extension-independent binary/text formats
  ([secondary lookup](test-app/src/main/ml-modules/root/findCustomerUrisViaCitationId.xqy#L1),
  [transform](test-app/src/main/ml-modules/transforms/toBinary.xqy#L1)).

The per-file ledger below maps every configuration/module/seed file to its
dependents. Deployment remains a prerequisite; none of this was deployed.

## 10. Observed conventions

1. **Driver plans, executor resources.** Contexts, partitions and factories carry
   serializable state; readers/writers create live clients and close iterators/
   streams. Keep process-local handles out of serialized state
   ([OpticReadContext](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticReadContext.java#L35),
   [writer factory](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteBatcherDataWriterFactory.java#L1)).
2. **Shared option mechanisms.** Constants live in Options; context helpers own
   common parsing, while builders own feature defaults. Preserve raw whitespace
   where intentional, notably embedding prompts, and do not silently rename
   legacy/case-sensitive keys
   ([Context](marklogic-spark-connector/src/main/java/com/marklogic/spark/Context.java#L19),
   [Langchain4jFactory:59](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/Langchain4jFactory.java#L59)).
3. **Errors/logging.** ConnectorException carries user-facing failures.
   `Util.MAIN_LOGGER` is the shared non-debug logger; class loggers add detail.
   Option/error labels use the ResourceBundle so Flux can override terminology;
   a new use of that lookup needs a corresponding message key
   ([Util:23](marklogic-spark-connector/src/main/java/com/marklogic/spark/Util.java#L23),
   [messages](marklogic-spark-connector/src/main/resources/marklogic-spark-messages.properties#L1)).
4. **Composition over per-format duplication.** RowConverter -> DocumentInputs
   -> optional DocumentPipeline -> DocBuilder -> writer; shared namespace,
   server-eval and URI helpers connect multiple features
   ([RowConverter](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/RowConverter.java#L1),
   [DocumentPipelineFactory](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipelineFactory.java#L31)).
5. **Integration fixture coupling is intentional.** TDEs, indexes, permissions
   and modules are part of the test contract. Preserve seed `test-config`
   membership or cleanup will delete needed fixtures
   ([integration base](marklogic-spark-connector/src/test/java/com/marklogic/spark/AbstractIntegrationTest.java#L40),
   [seed collections](test-app/src/main/ml-data/collections.properties#L1)).
6. **Build compatibility is explicit.** Java17,four-space Java indentation,
   lint warnings as errors, and Spark/Jackson alignment are declared project
   constraints. Examples have separate dependency graphs
   ([editor settings](.editorconfig#L1),
   [compiler flags](marklogic-spark-connector/build.gradle#L137),
   [version properties](gradle.properties#L1)).
7. **Compatibility paths matter.** Legacy/current archive layouts, document
   schema field order, option aliases and shared extension constructor
   contracts are user-visible interfaces, not incidental internals.

## 11. How to make a change

1. **Identify the route and contract first.** Determine which table, schema,
   batch/streaming mode and IO phase will consume the change. Confirm the
   feature is actually activated by the supplied options; declarations alone
   do not enforce it.
2. **Choose the narrow implementation seam:**

   | Change | Primary seam | Focused regression evidence to extend |
   | --- | --- | --- |
   | New/changed option | Options + consuming Context/builder + message alias + appropriate guide | Existing default/invalid/boundary/interaction tests for that consumer;preserve legacy spelling |
   | Optic/filter/aggregate | OpticScanBuilder,OpticReadContext,PlanUtil,FilterFactory | Pure plan/arithmetic tests plus DataFrame values;assert real server rows separately because current helper skips them |
   | Document search/metadata | DocumentContext,SearchQueryBuilder,ForestReader,DocumentRowBuilder | URI/query precedence,metadata categories,snapshot concurrency and forest partitions;update dependent indexes/modules |
   | Writer/URI/recovery | RowConverter,DocBuilder,WriteContext,WriteBatcherDataWriter | Stable URI/content/metadata,partial tails,success+failure counts and abort/retry semantics |
   | File/archive IO | Reader factory,FileContext,FileUtil,ContentWriter,archive iterators | Legacy/current metadata order,encoding,limit boundaries,missing entries and stream closure;do not substitute tiny files for a memory requirement |
   | Enrichment/model | DocumentPipelineFactory,selector/splitter/model factories,chunk producers | JSON/XML output shape,empty/missing selections,sidecar metadata and activation order;mock network where appropriate |
   | Extension callback | WriteListener/FileWriteListener and associated factory | Constructor/type errors,progress boundaries,retained failures,close/commit behavior |

3. **Keep directly dependent resources consistent.** A new view column may need
   a TDE and seed value; a renamed incremental hash needs an index; a new eval
   variable needs matching JS/XQuery. Keep namespace mappings and metadata
   category replacement semantics explicit.
4. **Validate the actual requirement when execution is approved.** Start with
   selected unit tests,then the relevant integration class(es). Add assertions
   that fail before the fix: distinct timeout values,singleton partition value,
   exact XML namespace/vector path,or exact byte/count threshold as appropriate.
   Test restart/idempotency and multi-process behavior separately when claimed.
   Run compilation with existing warning settings and package via shadowJar
   only when packaging/classpath behavior is part of the change.
5. **Review the delivery boundary.** Avoid leaking URI/API-key values into
   errors,notebooks or logs; keep generated outputs and credential overrides
   uncommitted. Update option documentation/examples if behavior changes.
   A passing task with IO suppression or disabled assertions is not enough:
   inspect the selected tests' actual assertions and JUnit results.

This playbook is a recommendation for future work. No implementation change,
test execution or deployment was performed by this analysis.

## 12. Gaps, risks and open questions

Priorities below are recommended triage order, not reproduced incident
severity. **Implemented discrepancy** means the code path establishes the
behavior; **inferred risk/evidence gap** still needs targeted execution.
No source defect was fixed as part of this read-only task.

| Priority | Finding and evidence | Consequence / next verification |
| --- | --- | --- |
| P1 | **Implemented discrepancy:** [ContextSupport:113](marklogic-spark-connector/src/main/java/com/marklogic/spark/ContextSupport.java#L113) reads connectionTimeout for both connect and read;[ContextSupportTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/ContextSupportTest.java#L29) supplies equal values | Separate read timeout cannot be configured through that code;add distinct connect/read values and assert actual client configuration |
| P1 | **Implemented discrepancy:** [CustomCodeBatch:17](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeBatch.java#L17) drops a supplied singleton partition value;[ReadWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/customcode/ReadWithCustomCodeTest.java#L1) lacks that regression | PARTITION is unbound for a legitimate one-partition batch read;compare with singleton streaming case |
| P1 | **Evidence gap:** [IOExceptionTestExecutionListener:19](marklogic-spark-connector/src/test/java/com/marklogic/spark/IOExceptionTestExecutionListener.java#L19) suppresses cause-chain IO errors;[Jenkinsfile:61](Jenkinsfile#L61) uses test command `|| true` | Green/collected results need interpretation;maintainer decision needed on retry/fail/skip policy and pipeline enforcement |
| P1 | **Inferred consistency risk:** [UriBatcher:59](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/UriBatcher.java#L59) timestamps URI enumeration;[ForestReader:185](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReader.java#L185) does not explicitly timestamp subsequent content search | Concurrent-update content snapshot guarantee is not established;add controlled updates between enumeration and fetch |
| P2 | **Implemented scope limit:** [microbatch readers](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticMicroBatchStream.java#L26) traverse finite plans;[MarkLogicWrite](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/MarkLogicWrite.java#L29) ignores epochs for deduplication | Do not market as CDC/exactly-once;verify retry/restart behavior with stable vs generated URIs |
| P2 | **Implemented interaction:** incremental filter is installed on [WriteBatcher](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteContext.java#L137),while deferred files use [separate PUT path](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteBatcherDataWriter.java#L1) | Combined streamFiles+incremental settings do not get the batcher's filter;decide whether to support,reject or document the combination |
| P2 | **Evidence gap:** [AbstractPushDownTest:40](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/AbstractPushDownTest.java#L40) bypasses traffic assertions for currentSpark | Correct returned values do not establish pushdown efficiency;restore reliable instrumentation before performance claims |
| P2 | **Inferred exposure risk:** [RedactionUtil:13](marklogic-spark-connector/src/main/java/com/marklogic/spark/RedactionUtil.java#L13) hint/pattern set omits client.uri and nuaKey | Those aliases may escape recommended Spark option redaction;no actual leak observed;test names and actual event/UI redaction without real secrets |
| P2 | **Implemented limit differences:** [ArchiveFileReader:66](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/ArchiveFileReader.java#L66) counts pairs;[MLCP reader:187](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MlcpArchiveFileReader.java#L187) counts raw entries;[FileContext:87](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileContext.java#L87) defaults limits off | Limits are opt-in,units differ,and tiny fixtures do not demonstrate global memory bounds;agree on compatibility/defaults before changing |
| P2 | **Implemented namespace overlap:** [DefaultSource:189](marklogic-spark-connector/src/main/java/com/marklogic/spark/DefaultSource.java#L189) and [OpticReadContext:61](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticReadContext.java#L61) discover type-prefixed settings as value params too | Experimental typed params can add unintended `type.<name>` schema/binding entries;[ReadRowsWithParamsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithParamsTest.java#L22) does not assert exact extra-column absence |
| P2 | **Inferred runtime gaps:** [NUA processor/client](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NucliaDocumentProcessor.java#L33) has best-effort IO/timeout paths,unbounded SSE collection and event-order assumptions | Mock output assertions do not cover network ordering,timeout,interruption or memory behavior;add controlled protocol tests before stronger guarantees |
| P3 | **Implemented lifetime issue:** [WriteProgressLogger:21](marklogic-spark-connector/src/main/java/com/marklogic/spark/WriteProgressLogger.java#L21) ignores zero reinitialization;client configurators are also JVM-global | Sequential jobs may inherit earlier logging/configuration;test multiple jobs in one JVM,not just fresh fixtures |
| P3 | **Implemented validation inconsistencies:** [Context:32](marklogic-spark-connector/src/main/java/com/marklogic/spark/Context.java#L32) long-to-int casts lack centralized bounds;[file export factory](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriterFactory.java#L36) accepts arbitrary nonempty compression as GZIP | Unknown/oversized input can behave unlike documented enums/limits;add focused upper-bound and typo tests before tightening compatibility |
| P3 | **Implemented writer edge cases:** [ArbitraryRowConverter:63](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/ArbitraryRowConverter.java#L63) removes file-path field only at index>1;[WriteContext:265](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteContext.java#L265) checks root-name conflict only while deriving default suffix | Test path column in first/second position and combined roots with explicit suffix/template;current intended behavior is under-specified |
| P3 | **Inferred retry/collision risk:** [ZIP naming/output](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ZipFileWriter.java#L1) uses timestamp-to-seconds plus partition and overwriting output;file abort does not roll back | Concurrent/retried exports need isolated collision/partial-file tests;not reproduced here |

### Documentation and example reconciliation

| Documented statement | Implemented/observed correction |
| --- | --- |
| [PySpark guide](docs/getting-started/pyspark.md#L20) says Scala2.12 | Current build uses Spark `_2.13`;this can affect installation/classpath compatibility |
| [Configuration](docs/configuration.md#L141) requires fromView | [Detailed Optic guide](docs/reading-data/optic.md#L62),implementation and accessor tests support others with single-request limits |
| [Generic file guide](docs/reading-data/reading-files/generic-file-support.md#L1) describes binaryFile-like rows | Current file readers emit eight-column document rows;binaryFile is separately accepted on write |
| [Custom-code guide](docs/reading-data/custom-code.md#L1) emphasizes partitioning with streaming | Batch custom-code partition discovery exists too,with the singleton defect above |
| [Writing guide](docs/writing.md#L1) has `writer.splitter.text` and base64 option casing discrepancies | Actual keys are write.splitter.text and write.embedder.base64Encode;legacy splitter.joinDelimiter really omits write and should not be silently renamed |
| [Read error guide](docs/reading-data/error-handling.md#L1) broadly describes failure propagation | File readers support abortOnFailure=false with format-specific recovery,including partial RDF output |
| [Contributor guide](CONTRIBUTING.md#L90) refers to root build/libs and direct8016 | Actual connector artifact is in module build/libs;tests default to Caddy8116 unless overridden |
| [Entity aggregation README](examples/entity-aggregation/README.md#L1) says Java11 | Its build uses Spark4.2;root supported build baseline is Java17 |
| [Model-factory Javadoc](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/Langchain4jFactory.java#L23) discusses Java11/dynamic factory loading | Current build is Java17 and pipeline constructs the LangChain4j factory directly;custom model function loading is still reflective |
| [Release setup](docs/getting-started/setup.md#L34),examples and [NOTICE](NOTICE.txt#L1) name older versions | Versioned release examples need not equal a development snapshot;separate3.0/3.1 examples,3.2-SNAPSHOT build and notice labels instead of treating all as one tested dependency graph |

### Maintainer questions

- Which Spark/Scala/JDK/MarkLogic combinations are release-tested rather than
  only documented,and should examples track the same connector generation?
- Should independent read timeout and singleton batch partition preservation be
  prioritized as regression fixes?
- What exact guarantees should snapshot,streamFiles+incremental,and streaming
  restart behavior provide?
- Should IO failures fail,retry or visibly skip instead of being suppressed,
  and how should pushdown traffic assertions work on Spark4?
- Are disabled-by-default ZIP limits and current archive count units deliberate
  long-term compatibility choices?
- What failure/memory policy should remote NUA enrichment promise,and which
  secret-bearing aliases must Spark redaction cover?

## 13. Glossary

| Term | Meaning in this repository |
| --- | --- |
| DataSource V2 / SPI | Spark table,scan,partition and writer interfaces;service entry discovers short name marklogic |
| Driver / executor | Driver discovers schema/partitions and commits aggregate results;executors own live per-partition IO |
| Optic / TDE | MarkLogic query plan API / template-driven document-to-row extraction |
| Forest | MarkLogic storage unit used for document read partitioning |
| Partition / bucket | Spark work assignment / a bounded server request inside an Optic partition |
| columnInfo / viewinfo | Server type metadata / internal view-row-bound analysis used by Optic planning |
| Document row | Ordered eight-field URI/content/format/metadata contract |
| RDF row | Six string fields:subject,predicate,object,datatype,lang,graph |
| DMSDK / WriteBatcher | Java Client Data Movement SDK / asynchronous document write batching |
| Sidecar | Separate extracted-text or chunk document associated with a source URI |
| Chunk / embedding | Selected or split text unit / model-produced numeric vector associated with it |
| NUA | Remote Nuclia processing API used by the alternate enrichment pipeline |
| Flux / MLCP archive | ZIP interchange formats carrying content plus document metadata;layouts differ |
| streamFiles | Deferred content streams within supported file/document paths,not Spark Structured Streaming |
| Microbatch offset | Serialized progress through this connector's finite planned read partitions,not a CDC log offset |
| Incremental write | Hash-based skip filter for unchanged document writes,not an exactly-once transaction protocol |
| test-config | Seed collection preserved by integration cleanup |

## 14. Review inventory and reconciliation

### Initial scope ledger

All603 baseline paths have individual records:548 text reviews,54 metadata-only
inspections and1 protected exclusion. The large JSON was read contiguously
through all15502 lines; a supplementary local JSON check confirmed500 records
and their envelope/field types. Binary/compressed payloads and the protected
environment file remain deliberately unread; noted configuration passwords were
withheld. No required text review is pending.

| Scope | Discovered files | Review state |
| --- | ---: | --- |
| Root configuration, documentation and scripts | 16 | 15 read in full; `.env` deliberately excluded from content review |
| Existing `.github/` prompt | 1 | Read in full |
| Docker configuration outside logs | 1 | Read in full |
| `docs/` | 24 | All read in full |
| `examples/` | 45 | 41 text files read (configuration passwords withheld); 4 binaries metadata-only |
| Root Gradle wrapper directory | 2 | Properties read; JAR metadata-only |
| Connector build configuration | 1 | Read in full |
| Connector production Java | 183 | All read in full |
| Connector production resources | 2 | Both read in full |
| Connector test Java | 147 | All read in full, including helpers and disabled/manual tests |
| Connector test Python | 1 | Read in full; manual sample, no assertions |
| Connector test resources | 99 | 51 text files read; 48 binary/compressed files metadata-only |
| Test-app build configuration | 2 | Read in full |
| Test-app application resources | 79 | 78 text files read (user passwords withheld); DOCX metadata-only |
| **Total** | **603** | **548 text reviews + 54 metadata-only inspections + 1 protected exclusion** |

### Completed per-file records

| File | Role | Review status |
| --- | --- | --- |
| [README.md](README.md) | Project purpose and support entry point | read-in-full |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Development, deployment, testing and manual Spark workflows | read-in-full |
| [docs/index.md](docs/index.md) | Supported platforms and connector generation | read-in-full |
| [analyze-repo.prompt.md](.github/prompts/analyze-repo.prompt.md) | User-requested analysis scope and output contract | read-in-full |
| [.copyrightconfig](.copyrightconfig) | Copyright-validation exclusions | read-in-full |
| [.editorconfig](.editorconfig) | Shared formatting; Java four-space indentation | read-in-full |
| [.gitignore](.gitignore) | Generated-output and local-configuration exclusions | read-in-full |
| [CODEOWNERS](CODEOWNERS) | Repository-wide review ownership | read-in-full |
| [LICENSE.txt](LICENSE.txt) | Apache 2.0 license | read-in-full |
| [NOTICE.txt](NOTICE.txt) | Third-party notices/license text; title3.1.2 differs from build snapshot and component entry3.1.0 | read-in-full, contiguous lines1-910 |
| [.env](.env) | Local environment configuration, protected by task scope | deliberately unread; values not accessed |
| [Jenkinsfile](Jenkinsfile) | CI deployment, testing, publication and regression workflow | read-in-full |
| [build.gradle](build.gradle) | Shared Java/JUnit/Jacoco/Sonar setup | read-in-full |
| [settings.gradle](settings.gradle) | Root module inclusion | read-in-full |
| [gradle.properties](gradle.properties) | Build/dependency properties; credential values not reproduced | read-in-full |
| [docker-compose.yaml](docker-compose.yaml) | MarkLogic and Caddy development services | read-in-full |
| [gradlew](gradlew) | POSIX wrapper launcher; not executed | read-in-full |
| [gradlew.bat](gradlew.bat) | Windows wrapper launcher; not executed | read-in-full |
| [wrapper properties](gradle/wrapper/gradle-wrapper.properties) | Root distribution pin | read-in-full |
| [wrapper JAR](gradle/wrapper/gradle-wrapper.jar) | Bootstrap binary;33entries,43764bytes,manifest present | metadata-only, not executed |
| [connector build](marklogic-spark-connector/build.gradle) | Dependencies, packaging, tests and publication | read-in-full |
| [test-app build](test-app/build.gradle) | Deployment and version-gated schema loading | read-in-full |
| [test-app properties](test-app/gradle.properties) | App ports/database; credential values not reproduced | read-in-full |
| [Caddyfile](docker/caddy/config/Caddyfile) | Sticky REST proxy configuration | read-in-full |
| [docs ignore rules](docs/.gitignore) | Jekyll generated-output exclusions | read-in-full |
| [Ruby pin](docs/.ruby-version) | Documentation Ruby version | read-in-full |
| [Gemfile](docs/Gemfile) | Jekyll/GitHub Pages dependencies | read-in-full |
| [Gemfile.lock](docs/Gemfile.lock) | Locked documentation dependencies | read-in-full |
| [site configuration](docs/_config.yml) | Theme, navigation and logo | read-in-full |
| [site logo](docs/assets/ProgressMarkLogic_PrimaryLogo_Stacked.svg) | Static SVG branding | read-in-full |
| [configuration](docs/configuration.md) | User-facing connection/read/write option tables | read-in-full |
| [getting started](docs/getting-started/getting-started.md) | Environment entry point | read-in-full |
| [setup](docs/getting-started/setup.md) | Example deployment | read-in-full |
| [Java guide](docs/getting-started/java.md) | Maven/Java usage | read-in-full |
| [PySpark guide](docs/getting-started/pyspark.md) | Installation and read/write examples | read-in-full |
| [Jupyter guide](docs/getting-started/jupyter.md) | Notebook integration | read-in-full |
| [reading overview](docs/reading-data/reading.md) | Read source categories | read-in-full |
| [Optic guide](docs/reading-data/optic.md) | Query, schema, pushdown, partition and microbatch behavior | read-in-full |
| [document guide](docs/reading-data/documents.md) | Search, metadata, secondary URIs and forest partitioning | read-in-full |
| [custom-code guide](docs/reading-data/custom-code.md) | Eval/invoke, variables, partitions and streaming | read-in-full |
| [read errors](docs/reading-data/error-handling.md) | Read-error contract | read-in-full |
| [file overview](docs/reading-data/reading-files/reading-files.md) | File source categories | read-in-full |
| [aggregate XML](docs/reading-data/reading-files/aggregate-xml.md) | Element splitting and URI extraction | read-in-full |
| [generic files](docs/reading-data/reading-files/generic-file-support.md) | Spark file selection and streamFiles | read-in-full |
| [RDF files](docs/reading-data/reading-files/rdf-data.md) | RDF formats, row schema and parsing errors | read-in-full |
| [ZIP files](docs/reading-data/reading-files/zip-files.md) | Archive entries and opt-in expansion limits | read-in-full |
| [writing guide](docs/writing.md) | Document/custom-code writes, splitting, embedding and save modes | read-in-full |

### Production-source batch ledger

The following groups and all individual files below were read in full, not
inferred from search results.

| Production group | Java files | Status |
| --- | ---: | --- |
| `com/marklogic/spark/` direct children | 14 | read-in-full |
| `spark/api/` | 2 | read-in-full |
| `spark/reader/` including all subpackages | 75 | read-in-full |
| `spark/core/ServerEvaluationCallFactory.java` | 1 | read-in-full |
| `spark/writer/` direct children | 14 | read-in-full |
| `spark/writer/customcode/` | 2 | read-in-full |
| `spark/writer/document/` | 2 | read-in-full |
| `spark/writer/rdf/` | 3 | read-in-full |
| `spark/writer/file/` | 16 | read-in-full |
| Remaining `spark/core/` | 46 | read-in-full |
| `com/marklogic/langchain4j/` | 5 | read-in-full |
| `spark/dom/` | 3 | read-in-full |
| **Java total** | **183** | **183 complete / 0 pending** |

| Production resource | Role | Status |
| --- | --- | --- |
| [DataSourceRegister service](marklogic-spark-connector/src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister) | Spark short-name registration | read-in-full |
| [messages](marklogic-spark-connector/src/main/resources/marklogic-spark-messages.properties) | Localizable/Flux-overridable option aliases and errors | read-in-full |

### Production Java: per-file ledger

**F = read-in-full.** Package-qualified labels distinguish repeated names.
This ledger describes each file's role; behavioral qualifications and evidence
are in the architecture, option reference and matching test records.

| File | Role | Status |
| --- | --- | --- |
| [spark/ConnectorException.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/ConnectorException.java) | Connector-facing runtime error type | F |
| [spark/Context.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/Context.java) | Serializable options and shared string/boolean/numeric parsing | F |
| [spark/ContextSupport.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/ContextSupport.java) | Connection properties,client creation,timeouts and metadata selection | F |
| [spark/DefaultSource.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/DefaultSource.java) | Spark provider,routing,schema inference and progress initialization | F |
| [spark/Experimental.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/Experimental.java) | Experimental API marker annotation | F |
| [spark/JsonRowSerializer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/JsonRowSerializer.java) | Spark JSONOptions/JacksonGenerator adapter | F |
| [spark/MarkLogicFileTable.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/MarkLogicFileTable.java) | Spark file-table schema,scan and export routing | F |
| [spark/MarkLogicTable.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/MarkLogicTable.java) | Optic/custom-code scan and MarkLogic write entry point | F |
| [spark/Options.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/Options.java) |175public option constants plus private NUA prefix and Javadoc contracts | F |
| [spark/ProgressLogger.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/ProgressLogger.java) | Interval-based progress counting | F |
| [spark/ReadProgressLogger.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/ReadProgressLogger.java) | Shared JVM read-progress logger | F |
| [spark/RedactionUtil.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/RedactionUtil.java) | Warns about likely-sensitive options not covered by Spark redaction | F |
| [spark/Util.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/Util.java) | Spark-session,format,permission,option-message and path helpers | F |
| [spark/WriteProgressLogger.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/WriteProgressLogger.java) | Shared JVM success/skipped progress loggers | F |
| [api/FileWriteListener.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/api/FileWriteListener.java) | ZIP file lifecycle/progress callback contract | F |
| [api/WriteListener.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/api/WriteListener.java) | MarkLogic write batch/progress/completion callback contract | F |
| [core/ChunkInputs.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/ChunkInputs.java) | Chunk text,classification,metadata and embedding work record | F |
| [core/DocumentInputs.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentInputs.java) | Source document and enrichment inputs | F |
| [core/DocumentPipeline.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipeline.java) | Standard/NUA document enrichment sequencing | F |
| [core/DocumentPipelineFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/DocumentPipelineFactory.java) | Option-based pipeline activation and selection | F |
| [core/ServerEvaluationCallFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/ServerEvaluationCallFactory.java) | Shared eval/invoke/file/variable construction | F |
| [classifier/ConfigHelper.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/ConfigHelper.java) | Semaphore endpoint,timeouts and extra parameters | F |
| [classifier/MockSemaphoreProxy.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/MockSemaphoreProxy.java) | Fixed classification response test hook | F |
| [classifier/SemaphoreProxy.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/SemaphoreProxy.java) | Classifier proxy boundary | F |
| [classifier/SemaphoreProxyImpl.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/SemaphoreProxyImpl.java) | Semaphore client calls and token retry integration | F |
| [classifier/SemaphoreTextClassifier.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/SemaphoreTextClassifier.java) | Text encoding,batching and classification adaptation | F |
| [classifier/TextClassifier.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TextClassifier.java) | Document/chunk classification contract | F |
| [classifier/TextClassifierFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TextClassifierFactory.java) | Host/mock activation and API-key token setup | F |
| [classifier/TokenGenerator.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TokenGenerator.java) | Token endpoint requests using configured API key | F |
| [classifier/TokenRefreshHandler.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/classifier/TokenRefreshHandler.java) | Unauthorized-response detection and one refresh/retry | F |
| [embedding/Chunk.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/Chunk.java) | Text-bearing chunk/vector mutation contract | F |
| [embedding/ChunkSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/ChunkSelector.java) | Existing-document chunk selection boundary | F |
| [embedding/ChunkSelectorFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/ChunkSelectorFactory.java) | JSON/XML selector and vector-option construction | F |
| [embedding/DOMChunk.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/DOMChunk.java) | XML chunk text and namespaced vector/model output | F |
| [embedding/DOMChunkSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/DOMChunkSelector.java) | XPath element selection and validation | F |
| [embedding/DocumentAndChunks.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/DocumentAndChunks.java) | Write operation bundled with selected chunks | F |
| [embedding/EmbeddingProducer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/EmbeddingProducer.java) | Embedding-production abstraction | F |
| [embedding/EmbeddingProducerFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/EmbeddingProducerFactory.java) | Embedding producer factory boundary | F |
| [embedding/JsonChunk.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/JsonChunk.java) | JSON text pointer and vector/model mutation | F |
| [embedding/JsonChunkSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/JsonChunkSelector.java) | JSON object/array chunk selection | F |
| [embedding/XmlChunkConfig.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/embedding/XmlChunkConfig.java) | XML text/vector names,namespaces and encoding defaults | F |
| [extraction/ExtractionResult.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/extraction/ExtractionResult.java) | Extracted text/metadata result | F |
| [extraction/ExtractionUtil.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/extraction/ExtractionUtil.java) | Extraction support helpers | F |
| [extraction/TextExtractor.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/extraction/TextExtractor.java) | Text extraction boundary | F |
| [extraction/TikaTextExtractor.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/extraction/TikaTextExtractor.java) | Tika text/metadata extraction and empty-content handling | F |
| [nuclia/DefaultNuaClient.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/DefaultNuaClient.java) | Upload,push,poll and SSE retrieval | F |
| [nuclia/MockNuaClient.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/MockNuaClient.java) | JSON response test hook without remote calls | F |
| [nuclia/NuaClient.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NuaClient.java) | NUA processing client boundary | F |
| [nuclia/NucliaDocumentProcessor.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NucliaDocumentProcessor.java) | Converts NUA responses into document/chunk inputs | F |
| [nuclia/NucliaEventCollector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/nuclia/NucliaEventCollector.java) | Collects SSE events and completion/error state | F |
| [splitter/AbstractChunkDocumentProducer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/AbstractChunkDocumentProducer.java) | Source/sidecar iteration,max-chunk grouping and URI construction | F |
| [splitter/AllTextSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/AllTextSelector.java) | Whole-document text selection | F |
| [splitter/ChunkAssembler.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/ChunkAssembler.java) | Chunk-to-document assembly contract | F |
| [splitter/ChunkAssemblerFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/ChunkAssemblerFactory.java) | Sidecar metadata/output options | F |
| [splitter/ChunkConfig.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/ChunkConfig.java) | Immutable chunk output configuration and builder | F |
| [splitter/DOMTextSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/DOMTextSelector.java) | XML text selection through XPath | F |
| [splitter/DefaultChunkAssembler.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/DefaultChunkAssembler.java) | Selects JSON/XML and in-source/sidecar output | F |
| [splitter/JsonChunkDocumentProducer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/JsonChunkDocumentProducer.java) | JSON source/sidecar chunks,classification and vectors | F |
| [splitter/JsonPointerTextSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/JsonPointerTextSelector.java) | Multi-pointer JSON text selection | F |
| [splitter/TextSelector.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/TextSelector.java) | Text selection contract | F |
| [splitter/TextSplitter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/TextSplitter.java) | Document text-to-chunks contract | F |
| [splitter/TextSplitterFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/TextSplitterFactory.java) | Text splitter factory boundary | F |
| [splitter/XmlChunkDocumentProducer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/core/splitter/XmlChunkDocumentProducer.java) | XML chunk containers,sidecars,classification and vectors | F |
| [dom/DOMHelper.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/dom/DOMHelper.java) | Hardened DOM/transformer/JDOM `SAXBuilder` construction and XPath support | F |
| [dom/NamespaceContextFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/dom/NamespaceContextFactory.java) | Builds shared namespace mapping from option prefixes | F |
| [dom/XPathNamespaceContext.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/dom/XPathNamespaceContext.java) | XPath NamespaceContext implementation | F |
| [reader/CustomLongOffset.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/CustomLongOffset.java) | Serialized long offset for finite microbatch readers | F |
| [reader/JsonRowDeserializer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/JsonRowDeserializer.java) | Spark JSON-to-InternalRow adapter | F |
| [reader/customcode/CustomCodeBatch.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeBatch.java) | Driver-side custom partition discovery for batch reads | F |
| [reader/customcode/CustomCodeContext.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeContext.java) | Serializable schema/options and simple/custom-schema distinction | F |
| [reader/customcode/CustomCodeMicroBatchStream.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeMicroBatchStream.java) | Finite custom-code partition offsets and microbatches | F |
| [reader/customcode/CustomCodePartition.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodePartition.java) | Optional external PARTITION value | F |
| [reader/customcode/CustomCodePartitionReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodePartitionReader.java) | Executor eval/invoke result iteration and JSON row parsing | F |
| [reader/customcode/CustomCodePartitionReaderFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodePartitionReaderFactory.java) | Serializable executor reader factory | F |
| [reader/customcode/CustomCodeScan.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeScan.java) | Batch/microbatch scan adapter | F |
| [reader/customcode/CustomCodeScanBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/customcode/CustomCodeScanBuilder.java) | Custom-code scan construction | F |
| [reader/document/DocumentBatch.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentBatch.java) | Forest partition and reader-factory planning | F |
| [reader/document/DocumentContext.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentContext.java) | Search/query,batch,metadata and snapshot settings | F |
| [reader/document/DocumentRowBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentRowBuilder.java) | Eight-column content/metadata row construction | F |
| [reader/document/DocumentRowSchema.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentRowSchema.java) | Document schema and name/order recognition | F |
| [reader/document/DocumentScan.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentScan.java) | Document scan adapter | F |
| [reader/document/DocumentScanBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentScanBuilder.java) | Document scan and limit pushdown configuration | F |
| [reader/document/DocumentTable.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/DocumentTable.java) | Document/triple read table | F |
| [reader/document/ForestPartition.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestPartition.java) | Forest-local URI range and timestamp state | F |
| [reader/document/ForestPartitionPlanner.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestPartitionPlanner.java) | Forest discovery and URI partition planning | F |
| [reader/document/ForestReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReader.java) | URI batches,secondary lookup,content/metadata fetch and document rows | F |
| [reader/document/ForestReaderFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/ForestReaderFactory.java) | Serializable document/triple executor reader construction | F |
| [reader/document/OpticTriplesReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/OpticTriplesReader.java) | Triple extraction for selected document URIs/graphs | F |
| [reader/document/SearchQueryBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/SearchQueryBuilder.java) | URI/raw/string query precedence and common REST options | F |
| [reader/document/UriBatcher.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/UriBatcher.java) | Batched URI enumeration with point-in-time timestamp | F |
| [reader/document/UrisPage.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/document/UrisPage.java) | URI enumeration page result | F |
| [reader/file/ArchiveFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/ArchiveFileReader.java) | Legacy/current Flux archive and deferred-read handling | F |
| [reader/file/FileBatch.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileBatch.java) | Whole-file Spark partition planning and Hadoop configuration capture | F |
| [reader/file/FileContext.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileContext.java) | File opening,encoding,compression,error policy and ZIP limits | F |
| [reader/file/FilePartition.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FilePartition.java) | Serializable grouped input file paths | F |
| [reader/file/FilePartitionReaderFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FilePartitionReaderFactory.java) | RDF/archive/JSONL/XML/ZIP/GZIP/generic precedence | F |
| [reader/file/FileScan.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileScan.java) | File scan adapter | F |
| [reader/file/FileScanBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileScanBuilder.java) | Builds file scans from Spark file index | F |
| [reader/file/FileUtil.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/FileUtil.java) | Byte reads,ZIP entry skipping and balanced file partitions | F |
| [reader/file/GenericFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/GenericFileReader.java) | Whole-file document row reader | F |
| [reader/file/GzipFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/GzipFileReader.java) | GZIP document row reader | F |
| [reader/file/JsonLinesFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/JsonLinesFileReader.java) | JSON-lines row reading and malformed-line policy | F |
| [reader/file/MaxBytesInputStream.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MaxBytesInputStream.java) | Per-entry byte-counting bounded stream | F |
| [reader/file/MlcpArchiveFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MlcpArchiveFileReader.java) | MLCP content/metadata and naked-property archive reading | F |
| [reader/file/MlcpMetadata.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MlcpMetadata.java) | MLCP metadata representation | F |
| [reader/file/MlcpMetadataConverter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/MlcpMetadataConverter.java) | MLCP XML metadata to Java Client metadata; DOCTYPE rejected (XXE) via `DOMHelper.newSecureSAXBuilder` | F |
| [reader/file/QuadStreamReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/QuadStreamReader.java) | Jena quad events to six-field rows | F |
| [reader/file/RdfErrorHandler.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfErrorHandler.java) | RDF parse warning/failure policy | F |
| [reader/file/RdfFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfFileReader.java) | RDF file/parser orchestration | F |
| [reader/file/RdfSerializer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfSerializer.java) | RDF value serialization for rows | F |
| [reader/file/RdfStreamReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfStreamReader.java) | Common Jena stream-to-row support | F |
| [reader/file/RdfUtil.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfUtil.java) | RDF language and parsing helpers | F |
| [reader/file/RdfZipFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/RdfZipFileReader.java) | RDF entries in ZIP archives | F |
| [reader/file/StreamingMode.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/StreamingMode.java) | Deferred IO phase enum,not Structured Streaming mode | F |
| [reader/file/TripleRowSchema.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/TripleRowSchema.java) | Six string columns for triples/quads | F |
| [reader/file/TripleStreamReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/TripleStreamReader.java) | Jena triple events to rows | F |
| [reader/file/ZipFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/ZipFileReader.java) | Generic ZIP document-entry reading | F |
| [reader/file/xml/AggregateXmlFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/AggregateXmlFileReader.java) | Aggregate XML fragment row reader | F |
| [reader/file/xml/AggregateXmlSplitter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/AggregateXmlSplitter.java) | StAX aggregate-element splitting and URI configuration | F |
| [reader/file/xml/StringHandleWithUriValue.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/StringHandleWithUriValue.java) | XML fragment handle carrying extracted URI | F |
| [reader/file/xml/UriElementExtractingReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/UriElementExtractingReader.java) | XML reader integration for URI extraction | F |
| [reader/file/xml/UriElementExtractingVisitor.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/UriElementExtractingVisitor.java) | URI element/namespace matching visitor | F |
| [reader/file/xml/ZipAggregateXmlFileReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/file/xml/ZipAggregateXmlFileReader.java) | Aggregate XML fragments within ZIP entries | F |
| [reader/filter/FilterFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/FilterFactory.java) | Spark-filter to Optic-filter conversion | F |
| [reader/filter/IsNotNullFilter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/IsNotNullFilter.java) | Non-null predicate translation | F |
| [reader/filter/IsNullFilter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/IsNullFilter.java) | Null predicate translation | F |
| [reader/filter/OpticFilter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/OpticFilter.java) | Optic predicate/binding abstraction | F |
| [reader/filter/ParentFilter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/ParentFilter.java) | Compound filter representation | F |
| [reader/filter/SingleValueFilter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/SingleValueFilter.java) | Scalar predicate value binding | F |
| [reader/filter/SqlConditionFilter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/filter/SqlConditionFilter.java) | SQL-condition filter representation | F |
| [reader/optic/OpticBatch.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticBatch.java) | Batch partition/reader-factory adapter | F |
| [reader/optic/OpticMicroBatchStream.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticMicroBatchStream.java) | Finite Optic partition offset/microbatch traversal | F |
| [reader/optic/OpticPartitionReader.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticPartitionReader.java) | Executor bucket requests and Spark row parsing | F |
| [reader/optic/OpticPartitionReaderFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticPartitionReaderFactory.java) | Serializable Optic reader construction | F |
| [reader/optic/OpticReadContext.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticReadContext.java) | Serializable plan/schema/options,pushdowns and request binding | F |
| [reader/optic/OpticScan.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticScan.java) | Batch/microbatch Optic scan adapter | F |
| [reader/optic/OpticScanBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/OpticScanBuilder.java) | Spark filter,projection,limit,Top-N and aggregate pushdown negotiation | F |
| [reader/optic/PlanAnalysis.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanAnalysis.java) | Serialized plan,timestamp and nested Partition/Bucket structures | F |
| [reader/optic/PlanAnalyzer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanAnalyzer.java) | Viewinfo,row-ID bounds,bucket planning and accessor fallback | F |
| [reader/optic/PlanUtil.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/PlanUtil.java) | Serialized Optic operators and Spark-expression mapping | F |
| [reader/optic/SchemaInferrer.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/reader/optic/SchemaInferrer.java) | columnInfo types,names,nullability and hidden-column handling | F |
| [writer/ArbitraryRowConverter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/ArbitraryRowConverter.java) | Arbitrary Spark rows to JSON/XML document inputs | F |
| [writer/BatchRetrier.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/BatchRetrier.java) | Failed-batch bisection and document retry | F |
| [writer/CommitMessage.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/CommitMessage.java) | Partition counts/failures returned to driver | F |
| [writer/DocBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/DocBuilder.java) | URI,metadata,extracted-text and chunk write assembly | F |
| [writer/DocBuilderFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/DocBuilderFactory.java) | Builder for URI/metadata/extraction output policy | F |
| [writer/FileRowConverter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/FileRowConverter.java) | Spark binaryFile rows to document inputs | F |
| [writer/MarkLogicWrite.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/MarkLogicWrite.java) | Batch/streaming factories,driver commit and graph completion | F |
| [writer/MarkLogicWriteBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/MarkLogicWriteBuilder.java) | Spark write construction | F |
| [writer/RowConverter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/RowConverter.java) | Row-to-document-input conversion and tail-flush contract | F |
| [writer/SparkRowUriMaker.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/SparkRowUriMaker.java) | Content/row URI templates and missing-value policy | F |
| [writer/StandardUriMaker.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/StandardUriMaker.java) | Regex replacement,prefix,UUID fallback and suffix | F |
| [writer/WriteBatcherDataWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteBatcherDataWriter.java) | Executor pipeline,WriteBatcher,stream PUT,retry and commit/abort | F |
| [writer/WriteBatcherDataWriterFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteBatcherDataWriterFactory.java) | Serializable MarkLogic executor writer factory | F |
| [writer/WriteContext.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/WriteContext.java) | Schema,threads,batches,URI/metadata,incremental and listener options | F |
| [writer/customcode/CustomCodeWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/customcode/CustomCodeWriter.java) | Batched string/JSON external variables and eval/invoke writes | F |
| [writer/customcode/CustomCodeWriterFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/customcode/CustomCodeWriterFactory.java) | Serializable custom-code writer factory | F |
| [writer/document/DocumentRow.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/document/DocumentRow.java) | Access to eight document columns and metadata | F |
| [writer/document/DocumentRowConverter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/document/DocumentRowConverter.java) | Document-schema conversion,templates and deferred file iterators | F |
| [writer/file/ArchiveFileIterator.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ArchiveFileIterator.java) | Deferred archive document/content iteration | F |
| [writer/file/ContentWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ContentWriter.java) | Raw/pretty/encoded document and metadata output | F |
| [writer/file/DocumentFileBatch.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileBatch.java) | Driver-side batch export lifecycle | F |
| [writer/file/DocumentFileWriteBuilder.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriteBuilder.java) | File-export write construction | F |
| [writer/file/DocumentFileWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriter.java) | Uncompressed document file output | F |
| [writer/file/DocumentFileWriterFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/DocumentFileWriterFactory.java) | Plain/GZIP/ZIP/RDF writer dispatch | F |
| [writer/file/FileCommitMessage.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/FileCommitMessage.java) | File-export partition commit contract | F |
| [writer/file/FileIterator.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/FileIterator.java) | Deferred file/content iterator boundary | F |
| [writer/file/FileUtil.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/FileUtil.java) | Output filesystem/path helpers | F |
| [writer/file/GzipFileIterator.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/GzipFileIterator.java) | Deferred GZIP content iteration | F |
| [writer/file/GzipFileWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/GzipFileWriter.java) | GZIP document export | F |
| [writer/file/MetadataEntryName.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/MetadataEntryName.java) | Legacy/current archive metadata-entry naming | F |
| [writer/file/RdfFileWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/RdfFileWriter.java) | RDF serialization,graph override and optional GZIP export | F |
| [writer/file/ZipCommitMessage.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ZipCommitMessage.java) | ZIP partition completion details | F |
| [writer/file/ZipFileIterator.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ZipFileIterator.java) | Deferred generic ZIP entry iteration | F |
| [writer/file/ZipFileWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/file/ZipFileWriter.java) | Metadata-first ZIP output,entry warnings and file listener callbacks | F |
| [writer/rdf/GraphWriter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/GraphWriter.java) | Driver graph-document creation and permissions | F |
| [writer/rdf/RdfRowConverter.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/RdfRowConverter.java) | Triple/quad rows grouped into graph-specific documents | F |
| [writer/rdf/TriplesDocument.java](marklogic-spark-connector/src/main/java/com/marklogic/spark/writer/rdf/TriplesDocument.java) | Up-to100-triple sem:triples document builder | F |
| [langchain4j/Langchain4jFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/Langchain4jFactory.java) | Default splitter/embedding factory and reflective model loader | F |
| [langchain4j/embedding/EmbeddingGenerator.java](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/embedding/EmbeddingGenerator.java) | Model request batching,prompt application and vector association | F |
| [langchain4j/splitter/CustomSplitter.java](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/splitter/CustomSplitter.java) | Deliberately simple custom-splitter demonstration/test support in main sources | F |
| [langchain4j/splitter/DocumentSplitterFactory.java](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/splitter/DocumentSplitterFactory.java) | Custom/regex/recursive LangChain4j splitter construction | F |
| [langchain4j/splitter/DocumentTextSplitter.java](marklogic-spark-connector/src/main/java/com/marklogic/langchain4j/splitter/DocumentTextSplitter.java) | Selected text to LangChain4j segments/chunk inputs | F |

### Test source records: infrastructure

Paths below are relative to `marklogic-spark-connector/src/test/`. All eight
records are **read-in-full**; none was executed. `I` denotes integration
infrastructure, `U` a local helper, and `M` a manual program.

| File | Kind; inputs/options and concrete behavior/assertions | Dependencies / caveats |
| --- | --- | --- |
| [AbstractIntegrationTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/AbstractIntegrationTest.java#L40) | I; Spark local[*], UTC; default Authors reader, Append writer; exception type/redaction assertions; metadata/XML helper namespace registration | Disposable deployed test-app, Spring; destructive cleanup preserves only `test-config`; IO suppression inherited |
| [TestConfig](marklogic-spark-connector/src/test/java/com/marklogic/spark/TestConfig.java#L15) | I; loads test-app property sources; port precedence JVM -> environment -> 8116 | Not itself an assertion class; local overrides were not read |
| [TestUtil](marklogic-spark-connector/src/test/java/com/marklogic/spark/TestUtil.java#L13) | I; inserts two XML docs with two collections, quality 10, two properties and metadata values, normal read/update plus another read role | Consumed by metadata/archive tests; no independent test methods |
| [RequiresMarkLogic11OrLower](marklogic-spark-connector/src/test/java/com/marklogic/spark/RequiresMarkLogic11OrLower.java#L10) | I; version execution condition <=11 enabled / >=12 disabled | Depends on marklogic-junit5 version discovery; no assertions |
| [IOExceptionTestExecutionListener](marklogic-spark-connector/src/test/java/com/marklogic/spark/IOExceptionTestExecutionListener.java#L14) | I; preserves AssertionError, suppresses cause-chain IOException except serialization failures | Broad suppression can hide nontransient IO defects; logs/sleeps rather than marks test skipped |
| [SerializeUtil](marklogic-spark-connector/src/test/java/com/marklogic/spark/SerializeUtil.java#L14) | U; Java ObjectOutputStream/ObjectInputStream round trip, fails assertion on exception | In-memory serialized objects; no external service itself |
| [TestProgram](marklogic-spark-connector/src/test/java/com/marklogic/spark/TestProgram.java#L14) | M; spark-submit, client URI and Authors query; prints collected rows | No assertions; requires reachable deployed server; contributor guide temporarily relocates it to main for packaging |
| [test_program.py](marklogic-spark-connector/src/test/python/test_program.py#L4) | M; PySpark submit, Authors query, `.show()` | No assertions; explicit direct 8016 endpoint in sample; secrets not reproduced |

### Test source records: plumbing, helpers and planning

All records below are **read-in-full**. `U` = unit/local; `I` = integration,
including apparently local methods that inherit the integration base and its
setup/cleanup. No disabled annotations occur in these files; the inherited
pushdown helper's version-conditional assertions are called out separately.

| File | Kind; options/input -> concrete assertions, including negative cases | Fixtures/dependencies and limitations |
| --- | --- | --- |
| [BuildConnectionPropertiesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/BuildConnectionPropertiesTest.java#L21) | U; `useDefaults` asserts digest/gateway; overrides basic/direct; URI alias retains separate database; sslEnabled true maps to default SSL protocol, false omits it | Pure maps; no actual TLS or authentication handshake |
| [ContextSupportTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/ContextSupportTest.java#L29) | I; direct host override connects; invalid host wraps UnknownHostException; direct/gateway flags; 100 clients constructed across 16 threads with four timeout options | Single-node server cannot prove multi-host routing. All timeout values equal: does not detect readTimeout miswiring |
| [GetSparkSessionTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/GetSparkSessionTest.java#L14) | U; `noSession` asserts exact ConnectorException when neither active nor default session exists | Relies on no residual Spark session; no fixture |
| [RedactionUtilTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/RedactionUtilTest.java#L18) | U; sensitive MarkLogic password/connectionString/API-key names detected; non-MarkLogic/basePath/query excluded; covering regex produces empty uncovered set; null/invalid regex leaves keys uncovered | Names only; no assertion for client.uri or NUA key |
| [DOMChunkSelectorTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/core/DOMChunkSelectorTest.java#L38) | U; five XPath text/attribute/mixed-content selections assert exact concatenated strings; namespace prefix resolves one chunk | Inline XML and `xpathNamespace.ex`; no invalid-selection cases here |
| [DocumentPipelineFactoryTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/core/DocumentPipelineFactoryTest.java#L20) | U; NUA defaults URL/120s, custom 300s, blank key/no options -> null pipeline; extraction-only; NUA plus classifier; NUA takes priority over ordinary extraction/splitting | Client configuration only, no NUA request; no polling/SSE/error assertions |
| [ConfigHelperTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/core/classifier/ConfigHelperTest.java#L23) | U; slash normalization, HTTPS/443 and `/token` defaults, all HTTP/port/path overrides, dynamic parameters; socket/connection defaults preserved, 30s/15s -> milliseconds; zero rejected | Semaphore config objects; no service required |
| [TokenRefreshHandlerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/core/classifier/TokenRefreshHandlerTest.java#L18) | U; success no refresh; standalone 401 -> one refresh/two attempts; second failure ConnectorException; other errors one attempt; 4010/alphanumeric partial codes rejected; null generator never refreshes | Lambdas/counters; does not call token endpoint |
| [DOMHelperTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/dom/DOMHelperTest.java#L16) | U; valid XML and namespace-aware local name; DOCTYPE/XXE/recursive entities rejected, source URI retained, no local-file contents in error | Inline payloads; not executed during review |
| [MakeEmbeddingModelTest](marklogic-spark-connector/src/test/java/com/marklogic/langchain4j/MakeEmbeddingModelTest.java#L29) | U; non-Function class rejected with class/interface/option in direct error; valid stub returns nonempty Optional | Stub below; no explicit context-class-loader assertion |
| [StubEmbeddingModelFunction](marklogic-spark-connector/src/test/java/com/marklogic/langchain4j/StubEmbeddingModelFunction.java#L19) | U helper; Function returns itself; dimension 0, empty embedding response | No tests/native models; consumed by MakeEmbeddingModelTest |
| [AbstractWriteTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/AbstractWriteTest.java#L12) | I base; CSV header, repartition, Append, write-test collection, URI prefix/suffix and normal permissions; Spark-version-dependent exception unwrap | `data.csv`, `temporal-data.csv`; inherited destructive cleanup; no standalone tests |
| [AbstractPushDownTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/AbstractPushDownTest.java#L18) | I base; Authors query, normally one partition; synchronized row counter; all row-count assertion helpers skipped on Spark 3.5/4.x | Authors TDE/seed; static listener not reset here; no independent tests |
| [AnalyzePlanTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/AnalyzePlanTest.java#L33) | I; partition counts 1/2/5 x batch sizes 0/5/15; requested partition count, gap-free unsigned-64-bit bucket bounds, 15 Authors across timestamped requests | Authors; helper swallows Future exceptions before final aggregate count; not a concurrency-stress proof |
| [CalculatePartitionsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/CalculatePartitionsTest.java#L15) | U; ten 10000-row cases assert partition/bucket counts at 0, 5000/5001, 6666/6667, 9999/10000/10001 and 3x3000 boundaries | No server |
| [InferSchemaTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/InferSchemaTest.java#L23) | I (inherited); all-TDE columnInfo -> exactly 36 non-rowid fields; strict JSON equality against expected schema | `allTypes-columnInfo-response.txt`, `allTypes-expected-spark-schema.json`; fixture parsing itself local |
| [MergeBucketsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/MergeBucketsTest.java#L14) | U; three contiguous buckets 0..1500 merge into exactly one with original outer bounds; one-bucket input stays one | No server |
| [PlanUtilTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PlanUtilTest.java#L18) | U; unqualified/view-qualified/schema+view-qualified names produce three schemaCol arguments with correct null qualifiers | In-memory Spark schema and JSON |
| [SerializeOpticReaderObjectsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/SerializeOpticReaderObjectsTest.java#L23) | I; plan JSON and bounds survive serialization; serialized reader factory creates reader successfully | `NoAuthors` view and connection; factory creation assertion is not distributed-cluster execution |
| [FilterFactoryTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/filter/FilterFactoryTest.java#L23) | U; contains/starts/ends quote escaping, `%`/`_`/`!` literal escaping and SQL-like input produce exact safe LIKE condition; unknown column rejected | In-memory filters and allowed-column set |
| [BuildSearchQueryTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/BuildSearchQueryTest.java#L18) | I; default comma/custom `!` transform parameters produce two correct pairs; odd list throws exact IllegalArgumentException | Client query objects, integration lifecycle; no actual named-transform invocation here |
| [MakeForestPartitionsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/MakeForestPartitionsTest.java#L20) | U; 2/3 forests, 1/3 partitions each, offsets including open-ended final partition and timestamp; oversized request caps partitions, no forests -> empty | Synthetic Forest objects; no server |

### Test source records: Optic reads and pushdowns

All 27 records below are **read-in-full** and integration tests. Together with
the seven Optic base/planning/serialization records above, all **34 Optic test
files** are complete. The default dependency is the deployed Authors TDE and
15 seeded author documents. `P` means inherited pushdown traffic assertions are
inactive on the current Spark 4.x build; it does not invalidate the separately
listed output assertions. No test was executed.

| File | Options/input -> concrete assertions and negative cases | Special fixtures, conditions or limitations |
| --- | --- | --- |
| [ReadFromNonRestApiServerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadFromNonRestApiServerTest.java#L22) | Query against non-REST server on 8001 -> exact helpful REST-app-server 404 error | Uses separate administrative endpoint; credentials not reproduced |
| [ReadRowsFromTempViewTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsFromTempViewTest.java#L22) | Temp view SQL returns 15; Base64Value nonnull -> one row; conflicting ID -> zero; qualified `locate` -> one matching row | Output correctness, not general SQL/pushdown coverage |
| [ReadRowsMultipleTimesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsMultipleTimesTest.java#L23) | Same uncached dataset count 3, insert projected row, count 4; numPartitions=1/batchSize=0 | `sparkTest.allTypes`; proves action-time freshness assertion, not cached/restart semantics |
| [ReadRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsTest.java#L22) | 3 partitions/batch5 -> 15 rows, 9 columns, IDs1..5; qualifiers and sys_tables; empty view ->0; bad query/auth rejected; nonnumeric or out-of-range partition/batch options exact errors | `NoAuthors`, system view; progress option smoke only |
| [ReadRowsWithAllSparkDataTypesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithAllSparkDataTypesTest.java#L41) | Explicit float/double/long/short/byte/null schema; binary byte[], true/false; exact date, UTC/Los Angeles timestamps, calendar interval | Saves/restores JVM timezone; does not cover arbitrary arrays/maps despite broad class name |
| [ReadRowsWithBasicAuthTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithBasicAuthTest.java#L22) | `authType=basic` returns15, exercising case-sensitive key | Mutates app-server authentication via management8002 before test and restores digest afterward; unsuitable for parallel shared-server runs |
| [ReadRowsWithInferredSchemaTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithInferredSchemaTest.java#L31) | All36 type values checked; nullable row retains36 columns; invalid ignored long->null; projected subset has2 columns/3rows | allTypes JSON/TDE; `allTypes` requires ML12; `@Order(1)` plus comment documents suite-order issue after writes |
| [ReadRowsWithParamsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadRowsWithParamsTest.java#L22) | Default string param, filter override, numeric default, explicitly typed integer filter; group/count and order/limit each return expected single row | Dynamic param/type prefixes; no invalid-type or prefix-collision assertion |
| [ReadStreamOfRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadStreamOfRowsTest.java#L22) | 3-partition microbatch write->15 output docs; 2-partition foreachBatch->15 rows/2batches; missing query exact error | Temp checkpoint; finite `processAllAvailable`; no restart/new-data/empty-query-result assertion; comment notes rare bucket-skew assumption |
| [ReadWithAccessorOtherThanFromViewTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadWithAccessorOtherThanFromViewTest.java#L24) | fromSearchDocs ->15 and URI string schema; limit/count10; fromLexicons group ->5, first count4 | Author collection/CitationID range index; test commentary on count pushdown is not request-shape assertion |
| [ReadWithClientUriTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadWithClientUriTest.java#L25) | Valid URI/encoded identity/database ->15; nonexistent DB, six malformed strings and nonnumeric ports rejected with expected messages | Dedicated encoded-identity user; comment documents duplicate row IDs on 3-node suite, resolved temporarily by reload; current Compose is single-node |
| [ReadWithJoinDocTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/ReadWithJoinDocTest.java#L19) | `joinDoc` JSON returned as string; parsed field equals1 | allTypes view/data; one partition/batch0 |
| [DisablePushDownAggregatesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/DisablePushDownAggregatesTest.java#L17) | Flag false ->5 groups, averages2.5/6.5/10.5/13/14.5 | P; disabled refers to option, not disabled JUnit test |
| [GroupByDuplicateColumnNamesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/GroupByDuplicateColumnNamesTest.java#L18) | Duplicate grouping key ->5 rows with repeated equal IDs; alias grouping explicitly asserts zero-valued IDs as existing bug behavior | P; `groupByTwoColumns` **disabled**, reason Spark4 debugging; do not advertise alias correctness |
| [PushDownCountTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownCountTest.java#L15) | Count15; NoAuthors count0 | P; helper expecting one server row is inactive. Reviewed builder rejects empty grouping, so plain-count pushdown remains unproved |
| [PushDownFilterTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownFilterTest.java#L47) | Equality/inequalities, AND/OR/NOT nesting, IN, null checks, qualifiers, contains/starts/ends and no-match counts; literal percent/underscore/quote match only literal control row; SQL-like input yields0; invalid column AnalysisException | P; temporarily inserts author controls and removes them after each; dated Jenkins8016 issue comment. OR/NOT with LIKE fall back to Spark |
| [PushDownFilterValueTypesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownFilterValueTypesTest.java#L28) | Numeric, boolean, string predicates over allTypes each return1; Java short/byte inputs exercised | Comments explicitly say binding overload correctness is inferred from output; dated connection-failure note, not disabled |
| [PushDownGroupByAvgTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByAvgTest.java#L18) | group/agg/qualified/multiple partitions -> averages2.5/6.5/10.5/13/14.5 | P; remote chance bucket-skew caveat in traffic bound |
| [PushDownGroupByCountTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByCountTest.java#L17) | One/two grouping keys and qualifiers -> counts4/4/4/1/2 with exact dates; no rows->0; ordering/limit permutations->4 rows, minimum count1 | P; old Spark3.3 conditional remains, not current-build proof |
| [PushDownGroupByManyAggregatesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByManyAggregatesTest.java#L19) | Five groups; all SUM/AVG/MIN/MAX/COUNT values asserted together | P; count uses nonnull LuckyNumber seed values, not null-count semantics |
| [PushDownGroupByMaxTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByMaxTest.java#L18) | group/agg/qualified/two partitions/explicit batch5 -> max4/8/12/13/15 | P; explicit batching must not be silently merged when user selected it |
| [PushDownGroupByMeanTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByMeanTest.java#L21) | mean/agg/qualified -> AVG-named output with same five averages | P |
| [PushDownGroupByMinTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupByMinTest.java#L18) | group/agg/qualified -> min1/5/9/13/14 | P |
| [PushDownGroupBySumTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownGroupBySumTest.java#L18) | group/agg/qualified -> sum10/26/42/13/29 | P |
| [PushDownOrderByAndLimitTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownOrderByAndLimitTest.java#L18) | One/two partitions, batch5, limits1/3/6/8/10, qualified/sort/multicolumn order -> exact counts, monotonic IDs, known descending names and secondary ordering | P; no global ordering promised without Spark sort when multiple partitions |
| [PushDownPivotTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownPivotTest.java#L23) | Date pivot->5 rows, per-date max4/8/12/13/15 | P; ten-server-row helper represents two jobs, inactive on4.x |
| [PushDownRequiredColumnsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/optic/PushDownRequiredColumnsTest.java#L26) | select/qualified/drop return15 correct values; absent dropped columns throw; empty view->0 | P; class explicitly acknowledges no assertion of actual server response column pruning |

### Test source records: documents, custom code and triples

All 12 records are **read-in-full**, integration tests with the common
deployment/cleanup requirements. Combined with the two planning/query-builder
records above, all nine document-reader files are reviewed; all three custom
reader and both triple-reader files are reviewed. No disabled methods appear
in this batch.

| File | Options/input -> assertions and negative cases | Fixtures/dependencies / strength of evidence |
| --- | --- | --- |
| [PushDownLimitTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/PushDownLimitTest.java#L18) | Author documents, one partition/forest: limit0->0, limit20->15; limit2 only asserts count<=6 | Weak limit2 assertion neither requires exactly2 nor counts server requests |
| [ReadDocumentRowsByUrisTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadDocumentRowsByUrisTest.java#L22) | Three newline URIs + matching collection/directory->3; qtext narrows to1; explicit URIs override complex query; wrong collection/directory->0; Unicode URI write/read roundtrip->1 | Authors; Unicode XML fixture; one qtext input also contains literal quote prefixes, so not a clean URI-normalization test |
| [ReadDocumentRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadDocumentRowsTest.java#L25) | Collection/directory->15; JSON content/format checked; qtext, XML/JSON structured/CTS/combined queries and named search options; transform params preserved including comma; invalid batch and transform errors surfaced | Authors, `data.csv`, `test-options`, `withParams`, `throwError`; snapshot=false and progress are smoke tests; direct connection intentionally expects unreachable Docker hostname; transform timeout retried once |
| [ReadDocumentRowsWithMetadataTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadDocumentRowsWithMetadataTest.java#L28) | All/individual metadata categories; two collections, read/update roles, quality10, two XML properties/two metadata values; omitted content/format/categories null | TestUtil inserts2 XML docs; assertions use foreach without an explicit row-count assertion |
| [ReadDocumentRowsWithPartitionCountsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadDocumentRowsWithPartitionCountsTest.java#L20) | Partitions/forest1,3,16,500 each return15; zero/nonnumeric rejected; three serialized query forms return15 | Authors; total partition count in comment is inferred, not asserted |
| [ReadFilteredDocumentRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadFilteredDocumentRowsTest.java#L35) | False-positive wildcard unfiltered->1, filtered->0; valid wildcard->1 in both modes; invalid boolean value->false/unfiltered1 | Trailing-wildcard index settings plus Authors; concrete filtering correctness, not benchmark |
| [ReadUrisViaSecondaryQueryTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/document/ReadUrisViaSecondaryQueryTest.java#L44) | Inline JS/XQuery, invoked module and temp code files expand2 primary URIs to5 exact URIs; dynamic variables produce3 | CitationID element/property indexes; `findCustomerUrisViaCitationId.xqy`; no duplicate-secondary-URI case |
| [ReadWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/customcode/ReadWithCustomCodeTest.java#L27) | Inline/file JS->2 strings, XQuery->3; invoke JS/XQuery->2 URI strings; custom schema objects/variables exact; forest partition code via all5 selectors yields all15 URIs; missing file/bad partition code fail; callTimeout1s interrupts1500ms sleep | Six reader/partition fixtures and deployed getAuthors/getAuthorObjects/getForests modules; default schema asserted URI:string; no single-partition **batch** case |
| [ReadStreamWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/customcode/ReadStreamWithCustomCodeTest.java#L23) | JS/XQuery/invoke partition IDs1..5 ->5 URI-template docs with matching values; distinct partition/reader vars->2 docs with reader var3; single-partition streaming->1 doc | `getBatchIds.sjs`, temp checkpoints; proves single streaming partition, not batch singleton or checkpoint restart |
| [SerializeCustomCodeReaderTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/customcode/SerializeCustomCodeReaderTest.java#L21) | Reader factory serialized then creates nonnull reader with explicit string schema | Live connection; creation smoke, not executor-host execution |
| [ReadTriplesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/triples/ReadTriplesTest.java#L20) | Explicit graph->8 with URI/language/datatype/null semantics; two graphs16; collections/directory/qtext/URI/query produce16 or32 because each seeded document belongs to2 graphs; default graph asserted after import | Two seeded taxonomy documents, `test-options`, `rdf/mini-taxonomy.xml`; graph vs collection semantics are intentionally different |
| [ReadTriplesWithBaseIriTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/triples/ReadTriplesWithBaseIriTest.java#L19) | Relative graph prepends base IRI for8 rows; absolute graph unchanged for8 | Two taxonomy seed graphs |

### Test source records: file readers

All **20** files below are **read-in-full**. All are integration tests unless
marked U; even local-only Spark file operations inherit integration cleanup
when extending the shared base. `streamFiles` cases are deferred IO, **not**
Structured Streaming. Fixtures themselves are recorded separately after full
text or metadata-only inspection.

| File | Kind; options/input -> assertions and negative cases | Fixtures/dependencies / conditions |
| --- | --- | --- |
| [FileBatchTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/FileBatchTest.java#L18) | I; more files than Spark parallelism -> parallelism partitions; one file ->1 | Synthetic path strings; real Spark session |
| [MakeFilePartitionsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/MakeFilePartitionsTest.java#L15) | U; odd/even distribution, excess/zero partitions, equal counts/single file; 12files/8partitions ->2,2,2,2,1,1,1,1; no empty partitions | No filesystem or server |
| [ReadGenericFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadGenericFilesTest.java#L34) | I; mixed files->4 eight-column rows (URI/content only), write preserves JSON/XML/text/binary; ISO encoding success/error; GZIP transcoding; spaces/literal%20/plus paths | mixed-files, encoding and generic-files; generic read-error abort path explicitly untested; one CSV test exercises Spark only |
| [ReadGzipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadGzipFilesTest.java#L21) | I; recursive3 files->3 exact URIs/content, one partition same; wrong format fails; abort=false skips ZIP and returns3 good files | gzip-files, mixed-files ZIP |
| [ReadZipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadZipFilesTest.java#L28) | I; buffered mixed ZIP->4 rows/documents; streaming->1 deferred archive row then4 docs; multiple paths5; recursive/glob6; time filters0/4; non-ZIP/no matching glob->0; missing path AnalysisException | zip-files and mixed-files; streaming content formats checked after writing |
| [ReadJsonLinesFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadJsonLinesFilesTest.java#L21) | I; 2lines->2 docs preserving nested object/missing field; indexed URIs and content-based templates; extensionless URI still JSON; ISO/GZIP/auto-GZIP->2 | json-lines fixtures; no malformed-JSON line assertion in this file |
| [ReadAggregateXmlFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadAggregateXmlFilesTest.java#L24) | I; matching plain/namespaced Employee->3 exact names/ages/URI suffixes/XML format; child URI/mixed content; no matches0; missing URI/invalid XML/encoding/path fail; abort=false skips missing-ID row->2 or bad file->3 | aggregates, encoding, large employees JSON as invalid XML, JUnit config as non-XML |
| [ReadAggregateXmlZipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadAggregateXmlZipFilesTest.java#L22) | I; two entries->4 exact fragments, duplicate archives8; mixed URI text; missing URI/error includes entry; non-ZIP0; non-XML entry fails; abort=false yields3 or0 as appropriate | Four aggregate ZIPs, mixed-files ZIP, large employees JSON |
| [ReadGzipAggregateXmlFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadGzipAggregateXmlFilesTest.java#L22) | I; GZIP XML->3 exact fragments; non-GZIP fails; abort=false valid+invalid inputs->3 | aggregate-gzips and plain employees XML |
| [ConvertMlcpMetadataTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ConvertMlcpMetadataTest.java#L31) | U; XML format, two collections, quality10, two properties/metadata values, read/update permissions; DOCTYPE/XXE in metadata and `permString` rejected without file content in error, no external DTD request | `mlcp-metadata/complete.xml`; inline payloads with `@TempDir` secret and local `HttpServer` |
| [ReadArchiveFileTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadArchiveFileTest.java#L36) | I; export/import2 XML docs verifies all/subset metadata and encoded format; first/second missing metadata abort or preserve0/1 valid rows; combined archives3; ISO content; empty doc roundtrip empty bytes/null text; streaming export also empty bytes | TestUtil, temp ZIPs, archive-files, ISO archive, seeded empty-file.txt; metadata names comment predates actual index-based format lookup |
| [ReadMlcpArchiveFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadMlcpArchiveFilesTest.java#L44) | I; paired metadata+content->2, multiple archives3; four document formats; each category/null columns; nested properties retained; invalid metadata fails/non-ZIP0; continue bad archive->2, missing second content->3 across files; DOCTYPE metadata fails without file content in error, skipped with abortOnFailure=false->2 | mlcp-archive-files; fixture intentionally asserts binary mislabeled JSON (known MLCP issue), not connector format correction |
| [ReadMlcpArchiveWithNakedPropertiesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadMlcpArchiveWithNakedPropertiesTest.java#L32) | I; naked-only writes no search-visible documents but collections/properties exist; mixed normal+naked->2 rows with null naked content/format, then one search-visible doc | two-naked/normal-and-naked ZIPs; bespoke pre-cleanup because normal search cleanup cannot find naked fragments |
| [ReadRdfFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadRdfFilesTest.java#L22) | I; XML8/empty0/Turtle32/JSON12/N3 25/NT8/TriG16/NQ4; exact selected S/P/O/datatype/lang/graph; consistent distinct blank IDs after write; unknown extension fails; continue CSV->8 and malformed+good quads->20 | rdf corpus; 20 includes four quads emitted before malformed-file error, despite misleading test message |
| [ReadRdfZipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadRdfZipFilesTest.java#L23) | I; two files40, duplicated input80, empty entry32, seven formats105 with subject counts; abort error identifies entry; continue returns68 including4 pre-error quads | five RDF ZIPs; demonstrates partial malformed-file results are retained |
| [ReadGzipRdfFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadGzipRdfFilesTest.java#L26) | I; seven compressed formats counts32/8/12/25/8/16/4 | Seven `.gz` counterparts; values delegated to other tests, counts only |
| [ReadZipBombProtectionTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadZipBombProtectionTest.java#L34) | I; generic byte10/count2, XML byte100/count1, RDF byte500/count3 fail with correct limit messages; generous/default/zero/negative permit4; nonnumeric options fail | mixed ZIP, aggregate ZIP, seven-format RDF ZIP; no streamed, Flux-archive, MLCP, directory-count or exact-equality boundary case |
| [StreamArchiveFileTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/StreamArchiveFileTest.java#L24) | I; deferred FileContext/null metadata rows; import2 docs/all collections; permissions-only drops collections; spaces become%20; two archives->4 docs | metadata-first archive fixtures; no legacy-streaming success assertion |
| [StreamGenericFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/StreamGenericFilesTest.java#L26) | I; 4 rows hold serialized FileContext and write4; space URI becomes%20; invalid permission role surfaces error | mixed-files, spaced CSV; explicitly no large-file memory bound test |
| [StreamGzipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/StreamGzipFilesTest.java#L24) | I; recursive3 GZIP rows carry FileContext; writes3, XML/JSON values correct and space URI encoded | gzip-files; no memory/large-file measurement |

### Test source records: core, document, custom-code and RDF writers

All 28 records are **read-in-full**; no disabled annotations in this batch.
Unless marked U/helper, they are integration tests. The default write fixture
is 200 CSV rows with explicit permissions and disposable `write-test`
collection. Integration-base cleanup/IO suppression still applies.

| File | Options/input -> assertions and negative cases | Fixtures/dependencies / limitations |
| --- | --- | --- |
| [BuildIncrementalWriteFilterTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/BuildIncrementalWriteFilterTest.java#L35) | U; incremental defaults hash key, no timestamp, canonical JSON, skipped consumer; every optional key/schema/view/exclusion/namespace value forwarded exactly | Configuration assertions only; actual exclusion hashing delegated to Java Client |
| [CommitResultsTestConsumer](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/CommitResultsTestConsumer.java#L16) | Helper; Map constructor, static success/failure/skipped/failed-URI and progress captures, explicit reset | Used by incremental/custom/error/archive tests; not itself an automated test |
| [IgnoreNullValuesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/IgnoreNullValuesTest.java#L21) | JSON `ignoreNullFields=true` omits missing values, preserves whitespace; XML likewise; nested JSON->XML missing field omitted, arrays produce repeated elements; special path column removed | empty-values.csv, nested-objects.txt; special path added last, not tested at first/second column |
| [IncrementalWriteTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/IncrementalWriteTest.java#L19) | First200 writes success/hash; identical second import200 skips/0writes; log and listener counts50/100/150/200; custom/default metadata keys; invalid filter config with continue-on-error ->0success/32failures/no docs | data.csv, cars.parquet, LogCaptor/commit helper; failure result asserted, exact retry call count not instrumented |
| [SerializeWriterObjectsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/SerializeWriterObjectsTest.java#L22) | Serialized standard writer factory creates nonnull writer | Live connection; no cluster-host test |
| [WriteArchiveOfFailedDocumentsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteArchiveOfFailedDocumentsTest.java#L28) | Mixed formats forcedJSON ->1success/3failures and3 failed-URI details; archived metadata retained;3 per-failing-partition ZIPs; invalid output path fails;500 forcedXML failures archived across4 files | mixed-files, 500-employees.json, temp dirs; no-failure case asserts200 docs but log absence only manual |
| [WriteContextTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteContextTest.java#L21) | U; wrong interface/missing Map constructor/missing listener class fail; absent/blank returnsnull; two suffix-stripped params delivered | Nested helper classes and commit helper |
| [WriteFileRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteFileRowsTest.java#L30) | Spark binaryFile writes4 formats/content; chained URI replacements; malformed pairs/missing quotes rejected; modificationTime/length template; case-insensitive document type and unknown extension; invalid type fails | mixed-files, JSON unknown-extension files; list assertion duplicates text URI and does not explicitly check XML replacement |
| [WritePartialBatchTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WritePartialBatchTest.java#L17) | Continue-on-error salvages1/4 mixed docs and5/10 JSON ZIP docs across two batches; default abort exposes invalid-JSON error | mixed-files, some-bad-json-docs.zip; verifies successful document retention, not rollback |
| [WriteRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsTest.java#L23) | Default/custom/multipart/tail batch writes200; URI/permissions/properties/metadata; temporal membership; zero threads/batch rejected before data; invalid permissions/auth/no-write identity fail during write or commit; temporal mixed input->1success/9failures; other DB error message clean and serializable-safe | data.csv, temporal fixtures, temporal config, no-write user; progress/pipeline batching tests mostly smoke |
| [WriteRowsWithFilePathTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsWithFilePathTest.java#L22) | Ten CSV rows with `marklogic_spark_file_path` get path+UUID URIs; persisted JSON has exactly original2 fields | data.csv; path column appended at index2, earlier-index bug untested |
| [WriteRowsWithJsonRootNameTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsWithJsonRootNameTest.java#L17) | Root wrapper plus nested JSON-pointer URI resolves values; punctuation/quotes escaped in root name | data.csv |
| [WriteRowsWithTransformTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsWithTransformTest.java#L34) | JSON->XML transform; default/custom delimiter params retain embedded commas; missing/throwing transform and odd params fail with expected messages | temporal-data.csv; transformToXml, withParams, throwError |
| [WriteRowsWithUriTemplateTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteRowsWithUriTemplateTest.java#L19) |200 exact two-field URIs override prefix/suffix; missing-value warning mode writes4 with2 UNRESOLVED UUIDs; four brace errors, missing/whitespace value rejected | data.csv, temporal-data.csv, missing-fields.txt; failure message includes entire source row, relevant to log-data handling |
| [WriteSparkJsonTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteSparkJsonTest.java#L32) | Spark JSON lines/array multiline/single object -> exact documents and absent null fields; binaryFile array preserved as one2-element array | spark-json text/JSON fixtures; usage demonstration with real assertions, not extra connector parser coverage |
| [WriteStreamOfRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteStreamOfRowsTest.java#L29) | CSV stream->9 URI-template documents with exact fields; invalid transform surfaces StreamingQueryException at processAllAvailable | inputForStream/Hogwarts.csv, temp checkpoint; no restart/idempotence case |
| [WriteWithBatchListenerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteWithBatchListenerTest.java#L22) | Listener counts200, receives2 params, Closeable called; throwing success callback does not fail200 writes; invalid interface fails/no docs | Nested listeners; callback error is intentionally nonfatal |
| [WriteXmlRowsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteXmlRowsTest.java#L22) | Authors->15 XML docs, default `.xml`, root/ns/no-ns, JSON-derived URI template; simultaneous JSON/XML root options rejected | Authors TDE; URI templates do not use XPath |
| [WriteDocumentRowsToMarkLogicTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/document/WriteDocumentRowsToMarkLogicTest.java#L34) | Copy2 docs preserving metadata->4 per collection; prefix does not add JSON suffix; explicit XML/BINARY type overrides suffix; invalid type fails; collections/permissions replace, properties/metadata values retain; toBinary transform readback BINARY for batch and streaming | TestUtil, employees.xml, toBinary; invalid-type message lists fewer formats than implementation accepts |
| [WriteExtractedTextTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/document/WriteExtractedTextTest.java#L28) | PDF/DOCX exact text/metadata; standalone Tika sanity; JSON colon normalization/XML namespaces; sidecar permissions fallback/override and invalid capability; dropSource removes source-uri; split extraction->5 chunks at10k; inline chunks; empty ZIP content accepted | Four extraction files, empty-entry ZIP, Tika parser test dependencies; no production parser installation performed |
| [WriteJsonRowsWithUriTemplateTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/document/WriteJsonRowsWithUriTemplateTest.java#L18) | ZIP JSON objects->2 field-based URIs; array pointer `/0/number` ->1 intact array document; Spark binaryFile object URI template succeeds | json-objects.zip, json-array.zip, single-object.json; contradicts older BinaryFile-template restriction commentary |
| [ProcessMultipleRowsWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/customcode/ProcessMultipleRowsWithCustomCodeTest.java#L18) | Batch5 single-string column (not named URI), comma/custom-semicolon delimiter and external var ->15 docs; custom schema JSON arrays ->15 exact objects | processMultipleUris*, processMultipleObjects modules; Authors |
| [ProcessStreamWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/customcode/ProcessStreamWithCustomCodeTest.java#L20) |3 fixed partition IDs passed through custom streaming reader/writer ->3 exact docs | Temp checkpoint; no restart |
| [ProcessWithCustomCodeTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/customcode/ProcessWithCustomCodeTest.java#L46) | Invoke/inline/file JS/XQuery ->3 docs; renamed/external vars, custom row object->15; default error propagates; continue-on-error->3 failures/0success | three-uris.csv, writer scripts, processUri/process-uri/processObject modules; progress test uses assertTrue(true), manual log observation only |
| [SerializeCustomCodeWriterTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/customcode/SerializeCustomCodeWriterTest.java#L23) | Custom factory serialization followed by nonnull writer construction | Connection; smoke |
| [AbstractWriteRdfTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/rdf/AbstractWriteRdfTest.java#L15) | Integration base/helper; GraphManager reads triple XML and asserts exact graph triple count | No standalone tests |
| [WriteQuadsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/rdf/WriteQuadsTest.java#L32) |16 quads ->4 graph docs, graph counts4/2/9/1, permissions; default graph override changes only1, graphOverride puts all16 in one;2partitions retain graph counts | three-quads.trig; partition document count >4 is distribution-dependent; graph permission list repeats G3 rather than default graph |
| [WriteTriplesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/rdf/WriteTriplesTest.java#L24) |8 triples in default/custom/override graph; conflicting graph options rejected; datatype vs xml:lang exclusive in storage and GraphManager output; later write uses new permissions | mini-taxonomy.xml, datatype-test.ttl; graph behavior intentionally differs from undocumented MLCP permission reuse |

### Test source records: file and enrichment writers

All 31 files below are **read-in-full**. All concrete classes are integration
tests unless U/manual/helper is stated. Filesystem outputs/checkpoints use
temporary directories. Native-model dependencies are not external API calls,
but their runtime compatibility has not been exercised by this review.

| File | Inputs/options -> concrete assertions; edge cases | Dependencies and evidence limits |
| --- | --- | --- |
| [FileUtilTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/FileUtilTest.java#L12) | U; URI->Hadoop path handles leading/no slash, bare file, opaque multi-colon name, spaces/plus/ampersand, strips nonopaque URI scheme/authority | Now constructs Hadoop Path, unlike earlier string-only regression test |
| [MetadataEntryNameTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/MetadataEntryNameTest.java#L13) | U; old/new metadata filenames, BINARY/JSON/TEXT format tags, upper/lowercase, `.JSON` document-name ambiguity, null/empty format generation | No archive IO |
| [PrettyPrintFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/PrettyPrintFilesTest.java#L26) | Exact XML/JSON whitespace and XML declaration behavior for individual files/ZIP; default compact content; streamFiles ignores pretty printing | pretty-print seed collection |
| [StreamArchiveWithBinaryExtensionsTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/StreamArchiveWithBinaryExtensionsTest.java#L71) | Four JSON/BINARY/TEXT-format sources, batch/stream export; streaming import without override infers extension; selective BINARY+.json transform restores binary, leaves ordinary JSON/TEXT-derivedJSON untouched; buffered archive read preserves all four format labels | hello.json, author1, DOCX seed, toBinary/toText; TEXT.json intentionally not preserved by binary-only override |
| [UriCountTestListener](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/UriCountTestListener.java#L16) | Helper; Map constructor captures params and cumulative counts; reset clears static state | Used by archive/ZIP listener tests |
| [WriteArchiveTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteArchiveTest.java#L44) | Six metadata-category variants->2docs/4entries; metadata first, URI prefix, content, collections/permissions/quality/properties; final listener2 exactly once; deferred rows URI-only and writer retrieves selected metadata | TestUtil; **metadata-values helper only pretty-prints**, no assertions on that category |
| [WriteArchiveWithEncodingTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteArchiveWithEncodingTest.java#L23) | ISO-8859-1 ZIP->reimport preserves supported chars and replaces unsupported pair with `??` in content AND metadata values | utf8-sample.json seed; mutates its metadata in setup |
| [WriteDocumentFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteDocumentFilesTest.java#L34) |15 author files with required fields, both buffered/deferred; creates missing/space/plus directories; opaque/space/no-slash URI names and content preserved | author seed, single-object.json; local filesystem only |
| [WriteDocumentGzipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteDocumentGzipFilesTest.java#L22) |15 `.json.gz` exports ->15 reads and15 imported docs with field assertions and rewritten URIs | author seed; real local GZIP round trip |
| [WriteDocumentZipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteDocumentZipFilesTest.java#L31) | Explicit1partition/forest->3ZIPs, repartition5->5; all15 authors re-read; timestamp-hour filename shape; opaque/scheme/spaced entry names preserved; deferred mode; threshold2 logs warning, threshold0 does not; listener4/8/12/15 and2params | author seed,3 forests, LogCaptor; name test intentionally omits minute/second equality |
| [WriteFilesWithEncodingTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteFilesWithEncodingTest.java#L36) | ISO XML/JSON round trips; XML pretty-print escapes otherwise-unrepresentable chars and preserves original text; JSON still substitutes; invalid charset fails | utf8-sample JSON/XML; raw `new String(bytes)` expectations assume default UTF-8 |
| [WriteRdfFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteRdfFilesTest.java#L24) | TTL/NT aliases/Thrift/Protobuf and TriX/TriG/NQ aliases ->2files and8rows; triple format drops graph; quads retain/override graph; lang/datatype preserved; empty input writes0files | example graph; TriX comment notes Jena diagnostic, not independently reproduced |
| [WriteRdfGzipFilesTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/WriteRdfGzipFilesTest.java#L24) |8 triples ->1 `.nt.gz` ->8rows; RDF ZIP option exact validation error | example graph |
| [ZipFileWriterListenerTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/file/ZipFileWriterListenerTest.java#L31) | U/local IO; absent listener no calls; content+metadata counts one URI, not2entries; interval1 yields1/2/2 with final duplicate; interval1000 yields final2; default0 final3 | Synthetic InternalRows/Hadoop config; listener-throw behavior not tested |
| [ClassifyAdHocTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/ClassifyAdHocTest.java#L14) | Manual/live Semaphore; extraction+chunks configured, only source collection membership asserted | Armstrong PDF; enabled by `SEMAPHORE_API_KEY` regex excluding values starting `changeme`; host/path environment; classification content manually inspected |
| [ClassifierTestUtil](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/ClassifierTestUtil.java#L6) | Helper; builds synthetic XML response with configurable ARTICLE count | Literal testing mock-classifier option, no service |
| [ClassifyExtractedTextTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/ClassifyExtractedTextTest.java#L22) | JSON/XML extraction metadata and classification tree;27 chunks inline/sidecar classified; batch10 ->3 mock calls; extra mock articles tolerated | Reference-architecture PDF/Tika, mock proxy; binary/no-extraction case sets neither host nor mock, so its one-doc assertion does **not** establish claimed warning behavior |
| [AddClassificationToJsonTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/AddClassificationToJsonTest.java#L22) | Mock document/chunk classification in source or sidecars, proxy closed; no server->no classification; without splitting->classification/no chunks;500char split->4 classified chunks | java-client-intro.json seed; does not verify live network/auth |
| [AddClassificationToXmlTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/classifier/AddClassificationToXmlTest.java#L20) | Mock document/chunk classification namespaced XML, source/sidecar; proxy close; no server missing classification; without splitting whole-doc classification | java-client-intro.xml |
| [NucliaAdHocTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/nuclia/NucliaAdHocTest.java#L16) | Manual live NUA write; no assertions | Armstrong PDF; enabled if `NUCLIA_NUA_KEY` is defined and matches `.*`; real credentials/network required but not accessed here |
| [ProcessWithNucliaTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/nuclia/ProcessWithNucliaTest.java#L35) | Mock JSON/XML sidecar1chunk, exact text, metadata, model name,2component vector, source URI and permissions; XML metadata stored as JSON string, vector xml:lang=zxx | java-client-intro.json; bypasses upload/poll/SSE, no networking/error/timeout assertions |
| [AbstractEmbeddingTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AbstractEmbeddingTest.java#L9) | Base/helper; expected model name `unknown`, resets TestEmbeddingModel after each test | Inherited integration lifecycle |
| [MinilmEmbeddingModelFunction](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/MinilmEmbeddingModelFunction.java#L13) | Helper; no-arg Function creates ONNX MiniLM; option `throwError` throws ConnectorException | Real native model, not remote embedding service |
| [TestEmbeddingModel](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/TestEmbeddingModel.java#L22) | Helper; counters/batch sizes/text capture; real native model or fixed3float vector; reset and nested TestChunk | Static native model initialization still happens in fixed-vector tests |
| [AddEmbeddingsFromTextTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsFromTextTest.java#L32) | Text->4 JSON/XML sidecars with embeddings/model names; different text chunks have different vector strings | java-client-intro.txt, native MiniLM; no semantic-quality benchmark |
| [AddEmbeddingsToJsonTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsToJsonTest.java#L32) | Source/sidecar/existing chunks;3 ML12-only cases assert4 typed vector rows; custom pointer/name and2.x name override; bad function/options propagated; no text->no vector; object root accepted; batch3->3/3/2, batch10->one4chunk call; prompt whitespace; invalid numeric batch; arbitrary CSV rows with/no URI modifier->9docs; exact base64 encoding and no lang field | intro/custom-chunks seed, Hogwarts CSV, MiniLM; vector TDEs required for ML12 tests; UUID-default test checks suffix/no slash, not UUID parsing |
| [AddEmbeddingsToXmlTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/embedding/AddEmbeddingsToXmlTest.java#L26) | Source/sidecar namespace/name variants, existing custom chunks;3 ML12 vector-query cases; missing selector fails; exact base64/model name/xml:lang; no-namespace explicit empty options | Intro/namespaced/custom seed docs, native model,3 vector TDEs; two no-match tests assert absence of old `//embedding`, **not current namespaced vector**, weakening negative evidence |
| [BadCustomSplitter](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/BadCustomSplitter.java#L6) | Empty helper used for missing Map-constructor failure | No independent assertions |
| [SplitJsonDocumentTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/SplitJsonDocumentTest.java#L24) | Default2 single-chunk sidecars; pointers concatenated, empty pointer serializes object, array selection serialized; source array stays unchanged; bad pointer/negative max rejected;3+1 sidecars, permission fallback/override, URI/root/type; custom splitter and params/errors; existing chunks preserved via splitter-chunks; XPath on JSON leaves source | intro/array/has-chunks seed docs, CustomSplitter/BadCustomSplitter; array test only exercises `/`, not every possible pointer |
| [SplitXmlDocumentTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/SplitXmlDocumentTest.java#L24) | XPath/ns->4 or2chunks; undeclared ns/negative sizes/overlap>max/invalid regex/oversize segment fail; regex join replacement;3+1 sidecars, permissions/URI/root/ns/JSON override; existing chunk element retained | Intro/small/namespaced/has-chunks seed; **xpath2Expression disabled**: Saxon TransformerFactory conflicts with StAX aggregate XML; some no-chunk checks use unqualified `//chunks` despite namespaced actual output |
| [SplitTextDocumentTest](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/splitter/SplitTextDocumentTest.java#L23) | maxChunks0 still yields sidecar for text,2chunks; unknown input format handles text;3+1 XML sidecars, URI/root/ns/perms overrides | intro.txt and hello.txt; unknown-format test comment refers to max0 but leaves current default1 |

### Test resources: per-file ledger

Paths are relative to
[the test resource root](marklogic-spark-connector/src/test/resources).
F = **read-in-full**, M = **metadata-only**.
Consumer names refer to the detailed linked test records above. Corpus inputs
loaded via a directory are not necessarily named individually by a test.

Binary inspection used ZIP central-directory names/order/declared sizes,
GZIP header/trailer magic/CRC field/ISIZE, PDF identification, and Parquet
header/footer magic. It did not validate CRC against inflated bytes, decode
Parquet schema/rows, execute embedded code, or read PDF/Office document text.
DOCX inspection listed11OOXML entries. Compressed fixtures can differ from
current plain-text counterparts; identical content is not assumed.

| Resource | Status; purpose/content or metadata | Consumers |
| --- | --- | --- |
| [500-employees.json](marklogic-spark-connector/src/test/resources/500-employees.json#L1) | F;464696bytes,15502lines;all lines1-15502 read contiguously. Array of500 unique-uri/value envelopes,not flat employees. Each value has22 string fields plus numeric point.lat/long;every URI filename stem matches value.GUID. Structure/count verified locally after full reading;individual identity/contact/financial-looking values are not reproduced and provenance was not independently verified | [Failed archives](marklogic-spark-connector/src/test/java/com/marklogic/spark/writer/WriteArchiveOfFailedDocumentsTest.java#L122):multiline JSON,repartition4,XML URI suffix,0stored/4archives/500archived rows asserted. [XML reader](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadAggregateXmlFilesTest.java#L138):non-XML error. [ZIP/XML reader](marklogic-spark-connector/src/test/java/com/marklogic/spark/reader/file/ReadAggregateXmlZipFilesTest.java#L92):non-ZIP input yields0entries |
| [README.md](marklogic-spark-connector/src/test/resources/README.md#L1) | F;large-JSON provenance/use note | Contributor documentation |
| [allTypes-columnInfo-response.txt](marklogic-spark-connector/src/test/resources/allTypes-columnInfo-response.txt#L1) | F;37columnInfo records including hidden rowid | Schema inference tests |
| [allTypes-expected-spark-schema.json](marklogic-spark-connector/src/test/resources/allTypes-expected-spark-schema.json#L1) | F;36qualified fields/types/nullability | Schema inference tests |
| [cars.parquet](marklogic-spark-connector/src/test/resources/cars.parquet) | M;2932bytes,PAR1header/footer,976byte metadata footer | TestProgram; IncrementalWriteTest asserts32failures |
| [data.csv](marklogic-spark-connector/src/test/resources/data.csv#L1) | F;BOM header docNum/docName,200rows | AbstractWriteTest and core writer tests |
| [junit-platform.properties](marklogic-spark-connector/src/test/resources/junit-platform.properties#L1) | F;ClassOrderer.OrderAnnotation | Entire suite |
| [logback.xml](marklogic-spark-connector/src/test/resources/logback.xml#L1) | F;console,connector/classifier DEBUG,root WARN,DMSDK ERROR,Jena appender suppression | Entire suite/log-capture tests |
| [temporal-data.csv](marklogic-spark-connector/src/test/resources/temporal-data.csv#L1) | F;one valid temporal row,whitespace-only field | WriteRowsTest,URI/null/transform tests |
| [temporal-data-with-invalid-rows.csv](marklogic-spark-connector/src/test/resources/temporal-data-with-invalid-rows.csv#L1) | F;9invalid temporal rows then1valid | WriteRowsTest |
| [three-uris.csv](marklogic-spark-connector/src/test/resources/three-uris.csv#L1) | F;3URI rows | ProcessWithCustomCodeTest |
| [aggregate-gzips/employees.xml.gz](marklogic-spark-connector/src/test/resources/aggregate-gzips/employees.xml.gz) | M;170bytes,ISIZE391 | ReadGzipAggregateXmlFilesTest |
| [aggregate-zips/employee-aggregates-copy.zip](marklogic-spark-connector/src/test/resources/aggregate-zips/employee-aggregates-copy.zip) | M;2XML entries,634bytes | ReadZipAggregateXmlFilesTest |
| [aggregate-zips/employee-aggregates.zip](marklogic-spark-connector/src/test/resources/aggregate-zips/employee-aggregates.zip) | M;2XML entries,634bytes | Aggregate ZIP/ZIP-limit tests |
| [aggregate-zips/json-employees.zip](marklogic-spark-connector/src/test/resources/aggregate-zips/json-employees.zip) | M;1JSON entry,464696bytes | Aggregate ZIP filtering tests |
| [aggregate-zips/xml-and-json.zip](marklogic-spark-connector/src/test/resources/aggregate-zips/xml-and-json.zip) | M;JSON then XML,465108bytes | ReadZipAggregateXmlFilesTest recovery |
| [aggregates/employees-namespace.xml](marklogic-spark-connector/src/test/resources/aggregates/employees-namespace.xml#L1) | F;3employees,one nested,default namespace | Aggregate XML reader tests |
| [aggregates/employees.xml](marklogic-spark-connector/src/test/resources/aggregates/employees.xml#L1) | F;3employees,one nested,one missing id,mixed content | Aggregate XML/toBinary/GZIP-negative tests |
| [archive-files/archive1.zip](marklogic-spark-connector/src/test/resources/archive-files/archive1.zip) | M;4entries,legacy content-first,absolute URIs | ReadArchiveFileTest |
| [archive-files/firstEntryInvalid.zip](marklogic-spark-connector/src/test/resources/archive-files/firstEntryInvalid.zip) | M;3entries,first doc missing metadata | ReadArchiveFileTest abort/continue |
| [archive-files/new-format-archive.zip](marklogic-spark-connector/src/test/resources/archive-files/new-format-archive.zip) | M;4entries,metadata-first | ReadArchiveFileTest deferred import |
| [archive-files/new-format-with-spaces.zip](marklogic-spark-connector/src/test/resources/archive-files/new-format-with-spaces.zip) | M;4entries,metadata-first,spaced URIs | ReadArchiveFileTest |
| [archive-files/secondEntryInvalid.zip](marklogic-spark-connector/src/test/resources/archive-files/secondEntryInvalid.zip) | M;3entries,second doc missing metadata | ReadArchiveFileTest partial success |
| [csv-files/empty-values.csv](marklogic-spark-connector/src/test/resources/csv-files/empty-values.csv#L1) | F;2rows,null,space,false | IgnoreNullValuesTest |
| [custom-code/my-partitions.js](marklogic-spark-connector/src/test/resources/custom-code/my-partitions.js#L1) | F;forest ID discovery JS | Custom-code partition tests |
| [custom-code/my-partitions.xqy](marklogic-spark-connector/src/test/resources/custom-code/my-partitions.xqy#L1) | F;forest ID discovery XQuery | Custom-code partition tests |
| [custom-code/my-reader.js](marklogic-spark-connector/src/test/resources/custom-code/my-reader.js#L1) | F;2string results | Custom-code file reader tests |
| [custom-code/my-reader.xqy](marklogic-spark-connector/src/test/resources/custom-code/my-reader.xqy#L1) | F;sequence1,2,3 | Custom-code file reader tests |
| [custom-code/my-writer.js](marklogic-spark-connector/src/test/resources/custom-code/my-writer.js#L1) | F;URI->JSON insert with permissions | ProcessWithCustomCodeTest |
| [custom-code/my-writer.xqy](marklogic-spark-connector/src/test/resources/custom-code/my-writer.xqy#L1) | F;URI->XML insert with permissions | ProcessWithCustomCodeTest |
| [encoding/medline.iso-8859-1.archive.zip](marklogic-spark-connector/src/test/resources/encoding/medline.iso-8859-1.archive.zip) | M;2legacy entries,6897bytes | ReadArchiveFileTest encoding |
| [encoding/medline.iso-8859-1.txt](marklogic-spark-connector/src/test/resources/encoding/medline.iso-8859-1.txt#L1) | F;entire Latin-1 XML,2citations,accented text | ReadGenericFilesTest |
| [encoding/medline2.iso-8859-1.xml.gz](marklogic-spark-connector/src/test/resources/encoding/medline2.iso-8859-1.xml.gz) | M;1618bytes,ISIZE5857 | ReadGenericFilesTest |
| [encoding/Unicode-named XML](marklogic-spark-connector/src/test/resources/encoding/太田佳伸のＸＭＬファイル.xml#L1) | F;Japanese name/text | Non-ASCII file-path tests |
| [extraction-files/armstrong_neil.pdf](marklogic-spark-connector/src/test/resources/extraction-files/armstrong_neil.pdf) | M;PDF1.5,51425bytes | Extraction XML,both ad-hoc service tests |
| [extraction-files/hello-world.docx](marklogic-spark-connector/src/test/resources/extraction-files/hello-world.docx) | M;13525bytes,11OOXML entries | WriteExtractedTextTest,Tika sanity |
| [extraction-files/marklogic-getting-started.pdf](marklogic-spark-connector/src/test/resources/extraction-files/marklogic-getting-started.pdf) | M;PDF1.5,251471bytes | WriteExtractedTextTest |
| [extraction-files/marklogic-reference-architecture.pdf](marklogic-spark-connector/src/test/resources/extraction-files/marklogic-reference-architecture.pdf) | M;PDF1.5,88277bytes | Extraction glob,ClassifyExtractedTextTest |
| [generic-files/has+plus.json](marklogic-spark-connector/src/test/resources/generic-files/has+plus.json#L1) | F;hello object,plus path | ReadGenericFilesTest |
| [generic-files/with-spaces/hello%20world.json](marklogic-spark-connector/src/test/resources/generic-files/with-spaces/hello%2520world.json#L1) | F;literal percent-20 filename;link escapes percent | ReadGenericFilesTest |
| [generic-files/with-spaces/medline iso 8859 1.txt](<marklogic-spark-connector/src/test/resources/generic-files/with-spaces/medline iso 8859 1.txt#L1>) | F;entire Latin-1 XML,spaced path | ReadGenericFilesTest |
| [generic-files/with-spaces/three uris.csv](<marklogic-spark-connector/src/test/resources/generic-files/with-spaces/three uris.csv#L1>) | F;3URI CSV | ReadGenericFilesTest/Spark CSV comparison |
| [gzip-files/hello.xml.gz](marklogic-spark-connector/src/test/resources/gzip-files/hello.xml.gz) | M;46bytes,ISIZE21 | ReadGzipFilesTest |
| [gzip-files/level1/hello.txt.gz](marklogic-spark-connector/src/test/resources/gzip-files/level1/hello.txt.gz) | M;42bytes,ISIZE12 | ReadGzipFilesTest |
| [gzip-files/level1/level2/hello world.json.gz](<marklogic-spark-connector/src/test/resources/gzip-files/level1/level2/hello world.json.gz>) | M;49bytes,ISIZE18 | ReadGzipFilesTest |
| [inputForStream/Hogwarts.csv](marklogic-spark-connector/src/test/resources/inputForStream/Hogwarts.csv#L1) | F;9rows,2missing House values,BOM header | Streaming writes,arbitrary-row embeddings |
| [json-lines/missing-fields.txt](marklogic-spark-connector/src/test/resources/json-lines/missing-fields.txt#L1) | F;4objects,absent/empty id | URI-template warning/failure tests |
| [json-lines/nested-objects.txt](marklogic-spark-connector/src/test/resources/json-lines/nested-objects.txt#L1) | F;2nested objects/arrays,missing hello | JSON-lines/null-handling tests |
| [json-lines/nested-objects.txt.gz](marklogic-spark-connector/src/test/resources/json-lines/nested-objects.txt.gz) | M;126bytes,ISIZE131 | ReadJsonLinesFilesTest |
| [json-lines/objects-iso-8859-1.txt](marklogic-spark-connector/src/test/resources/json-lines/objects-iso-8859-1.txt#L1) | F;2objects fully Latin-1 decoded | ReadJsonLinesFilesTest |
| [json-unrecognized-extension/hello1](marklogic-spark-connector/src/test/resources/json-unrecognized-extension/hello1#L1) | F;extensionless JSON | WriteFileRowsTest |
| [json-unrecognized-extension/hello2.weirdextension](marklogic-spark-connector/src/test/resources/json-unrecognized-extension/hello2.weirdextension#L1) | F;unknown-extension JSON | WriteFileRowsTest |
| [mixed-files/hello.json](marklogic-spark-connector/src/test/resources/mixed-files/hello.json#L1) | F;JSON object | Generic/binary-file/failure-archive/partial/transform tests |
| [mixed-files/hello.txt](marklogic-spark-connector/src/test/resources/mixed-files/hello.txt#L1) | F;one-line text | Same corpus;SplitTextDocumentTest |
| [mixed-files/hello.xml](marklogic-spark-connector/src/test/resources/mixed-files/hello.xml#L1) | F;hello element | Same corpus |
| [mixed-files/hello2.txt.gz](marklogic-spark-connector/src/test/resources/mixed-files/hello2.txt.gz) | M;43bytes,ISIZE12;generic reads treat as binary | Same corpus |
| [mlcp-archive-files/all-four-document-types/mlcp-binary.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/all-four-document-types/mlcp-binary.zip) | M;2entries,metadata/GZIP binary | ReadMlcpArchiveFilesTest |
| [mlcp-archive-files/all-four-document-types/mlcp-json.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/all-four-document-types/mlcp-json.zip) | M;2entries,metadata/JSON | ReadMlcpArchiveFilesTest |
| [mlcp-archive-files/all-four-document-types/mlcp-text.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/all-four-document-types/mlcp-text.zip) | M;2entries,metadata/text | ReadMlcpArchiveFilesTest |
| [mlcp-archive-files/all-four-document-types/mlcp-xml.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/all-four-document-types/mlcp-xml.zip) | M;2entries,metadata/XML | ReadMlcpArchiveFilesTest |
| [mlcp-archive-files/complex-properties.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/complex-properties.zip) | M;2entries,6608bytes | MLCP nested-property tests |
| [mlcp-archive-files/files-with-all-metadata.mlcp.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/files-with-all-metadata.mlcp.zip) | M;4entries,2metadata/content pairs | MLCP category mapping tests |
| [mlcp-archive-files/missing-content-entry.mlcp.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/missing-content-entry.mlcp.zip) | M;3entries,second content absent | MLCP abort/continue tests |
| [mlcp-archive-files/normal-and-naked-entry.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/normal-and-naked-entry.zip) | M;5entries:2dirs,naked properties,normal pair | ReadMlcpArchiveWithNakedPropertiesTest |
| [mlcp-archive-files/two-naked-entries.zip](marklogic-spark-connector/src/test/resources/mlcp-archive-files/two-naked-entries.zip) | M;2naked entries | ReadMlcpArchiveWithNakedPropertiesTest |
| [mlcp-metadata/complete.xml](marklogic-spark-connector/src/test/resources/mlcp-metadata/complete.xml#L1) | F;format/collections/permission references/quality10/metadata/properties | ConvertMlcpMetadataTest |
| [rdf/bad-quads.trig](marklogic-spark-connector/src/test/resources/rdf/bad-quads.trig#L1) | F;unterminated graph,4preceding statements | ReadRdfFilesTest partial-error output |
| [rdf/blank-nodes.xml](marklogic-spark-connector/src/test/resources/rdf/blank-nodes.xml#L1) | F;shared RDF blank-node ID | ReadRdfFilesTest |
| [rdf/datatype-test.ttl](marklogic-spark-connector/src/test/resources/rdf/datatype-test.ttl#L1) | F;plain/language string,integer | WriteTriplesTest |
| [rdf/each-rdf-file-type.zip](marklogic-spark-connector/src/test/resources/rdf/each-rdf-file-type.zip) | M;7formats,9869bytes | ReadRdfZipFilesTest105rows,ZIP limits |
| [rdf/empty-taxonomy.xml](marklogic-spark-connector/src/test/resources/rdf/empty-taxonomy.xml#L1) | F;empty RDF root | ReadRdfFilesTest0rows |
| [rdf/englishlocale.ttl](marklogic-spark-connector/src/test/resources/rdf/englishlocale.ttl#L1) | F;Turtle literals/languages | ReadRdfFilesTest32rows |
| [rdf/englishlocale2.ttl.gz](marklogic-spark-connector/src/test/resources/rdf/englishlocale2.ttl.gz) | M;ISIZE1309 | ReadGzipRdfFilesTest32rows |
| [rdf/good-and-bad-rdf.zip](marklogic-spark-connector/src/test/resources/rdf/good-and-bad-rdf.zip) | M;bad-quads then Turtle | ReadRdfZipFilesTest recovery |
| [rdf/has-empty-entry.zip](marklogic-spark-connector/src/test/resources/rdf/has-empty-entry.zip) | M;empty RDF then Turtle | ReadRdfZipFilesTest32rows |
| [rdf/mini-taxonomy.xml](marklogic-spark-connector/src/test/resources/rdf/mini-taxonomy.xml#L1) | F;8URI/language/typed triples | ReadRdfFilesTest,WriteTriplesTest |
| [rdf/mini-taxonomy2.xml.gz](marklogic-spark-connector/src/test/resources/rdf/mini-taxonomy2.xml.gz) | M;ISIZE958 | ReadGzipRdfFilesTest8rows |
| [rdf/multiple-blank-nodes.ttl](marklogic-spark-connector/src/test/resources/rdf/multiple-blank-nodes.ttl#L1) | F;2anonymous restriction nodes | ReadRdfFilesTest distinct blank IDs |
| [rdf/semantics.json](marklogic-spark-connector/src/test/resources/rdf/semantics.json#L1) | F;RDF/JSON URI,bnode,literal,datatype,language | ReadRdfFilesTest12rows |
| [rdf/semantics.n3](marklogic-spark-connector/src/test/resources/rdf/semantics.n3#L1) | F;prefixes/relative IRIs/vocabulary | ReadRdfFilesTest25rows |
| [rdf/semantics.nq](marklogic-spark-connector/src/test/resources/rdf/semantics.nq#L1) | F;4statements,one default graph | ReadRdfFilesTest4rows |
| [rdf/semantics.nt](marklogic-spark-connector/src/test/resources/rdf/semantics.nt#L1) | F;8triples plus commented equivalent | ReadRdfFilesTest8rows |
| [rdf/semantics2.json.gz](marklogic-spark-connector/src/test/resources/rdf/semantics2.json.gz) | M;ISIZE1602 | ReadGzipRdfFilesTest12rows |
| [rdf/semantics2.n3.gz](marklogic-spark-connector/src/test/resources/rdf/semantics2.n3.gz) | M;ISIZE2907 | ReadGzipRdfFilesTest25rows |
| [rdf/semantics2.nq.gz](marklogic-spark-connector/src/test/resources/rdf/semantics2.nq.gz) | M;ISIZE759 | ReadGzipRdfFilesTest4rows |
| [rdf/semantics2.nt.gz](marklogic-spark-connector/src/test/resources/rdf/semantics2.nt.gz) | M;ISIZE1324 | ReadGzipRdfFilesTest8rows |
| [rdf/three-quads.trig](marklogic-spark-connector/src/test/resources/rdf/three-quads.trig#L1) | F;3named+default graphs,16statements | ReadRdfFilesTest,WriteQuadsTest |
| [rdf/three-quads2.trig.gz](marklogic-spark-connector/src/test/resources/rdf/three-quads2.trig.gz) | M;ISIZE1010 | ReadGzipRdfFilesTest16rows |
| [rdf/turtle-triples.txt](marklogic-spark-connector/src/test/resources/rdf/turtle-triples.txt#L1) | F;Turtle with unknown extension | ReadRdfFilesTest |
| [rdf/two-rdf-files.zip](marklogic-spark-connector/src/test/resources/rdf/two-rdf-files.zip) | M;Turtle+XML,2267bytes | ReadRdfZipFilesTest40rows |
| [spark-json/array-of-objects.json](marklogic-spark-connector/src/test/resources/spark-json/array-of-objects.json#L1) | F;2objects,different fields | WriteSparkJsonTest |
| [spark-json/json-array.zip](marklogic-spark-connector/src/test/resources/spark-json/json-array.zip) | M;1array entry,138bytes | WriteJsonRowsWithUriTemplateTest |
| [spark-json/json-lines.txt](marklogic-spark-connector/src/test/resources/spark-json/json-lines.txt#L1) | F;2objects,first trailing comma | WriteSparkJsonTest uses Spark parser |
| [spark-json/json-objects.zip](marklogic-spark-connector/src/test/resources/spark-json/json-objects.zip) | M;2objects,118bytes | WriteJsonRowsWithUriTemplateTest |
| [spark-json/single-object.json](marklogic-spark-connector/src/test/resources/spark-json/single-object.json#L1) | F;number,nested parent/child | Spark JSON/binaryFile/template/spaced-URI tests |
| [spark-json/some-bad-json-docs.zip](marklogic-spark-connector/src/test/resources/spark-json/some-bad-json-docs.zip) | M;10entries,126bytes | WritePartialBatchTest5valid docs |
| [zip-files/child/logback.zip](marklogic-spark-connector/src/test/resources/zip-files/child/logback.zip) | M;1XML entry,720bytes | ReadZipFilesTest recursive/glob |
| [zip-files/empty-entry.zip](marklogic-spark-connector/src/test/resources/zip-files/empty-entry.zip) | M;1empty text entry | ZIP corpus;WriteExtractedTextTest |
| [zip-files/mixed-files.zip](marklogic-spark-connector/src/test/resources/zip-files/mixed-files.zip) | M;4mixed-format entries,99bytes | ReadZipFilesTest,ZIP limits,GZIP negative |

Additional metadata review: all four wrapper JARs have33entries/43764bytes and
a manifest. The getting-started employee ZIP has1002entries (two directories
and1000documents),641071declared bytes. Its full listing was generated, but only
shape/counts were reviewed, not every UUID filename or embedded JSON. The
test-app DOCX has the same listed size/entry shape as the extraction fixture.
No binary is claimed read-in-full.

NOTICE is a notices/license report, not a resolved dependency lock or proof of
license compliance. It contains Apache/BSD/EDL/EPL/JDOM/MIT/Unicode text and
source-availability notices. No legal-compliance audit was performed.

### Test-app: per-file ledger

All rows are **read-in-full**, except the explicitly marked binary and
withheld credential values. Paths are relative to
[test-app/src/main](test-app/src/main). Author files share the Authors TDE,
Optic pushdown/custom-write/document-export tests; enrichment seeds share
splitter/embedding/classifier tests, as detailed above.

| File | Role and dependents |
| --- | --- |
| [ml-config/databases/content-database.json](test-app/src/main/ml-config/databases/content-database.json#L1) | Wildcard/CitationID/incremental-hash indexes; read filters,secondary URI,incremental writes |
| [ml-config/databases/schemas-database.json](test-app/src/main/ml-config/databases/schemas-database.json#L1) | Schemas database placeholder; TDE deployment |
| [ml-config/security/roles/spark-user-role.json](test-app/src/main/ml-config/security/roles/spark-user-role.json#L1) | REST/eval/invoke/URI/collection permissions for connector tests |
| [ml-config/security/users/spark-no-write-user.json](test-app/src/main/ml-config/security/users/spark-no-write-user.json#L1) | REST-reader only; WriteRowsTest negative; password withheld |
| [ml-config/security/users/spark-test-user.json](test-app/src/main/ml-config/security/users/spark-test-user.json#L1) | Main connector identity; password withheld |
| [ml-config/security/users/spark-test-user2.json](test-app/src/main/ml-config/security/users/spark-test-user2.json#L1) | Symbol-containing identity for URI decoding; password withheld |
| [ml-config/temporal/axes/temporal-system-axis.json](test-app/src/main/ml-config/temporal/axes/temporal-system-axis.json#L1) | systemStart/systemEnd references; temporal writes |
| [ml-config/temporal/axes/temporal-valid-axis.json](test-app/src/main/ml-config/temporal/axes/temporal-valid-axis.json#L1) | validStart/validEnd references; temporal writes |
| [ml-config/temporal/collections/temporal-collection.json](test-app/src/main/ml-config/temporal/collections/temporal-collection.json#L1) | Bitemporal collection,updates-admin-override; WriteRowsTest |
| [ml-schemas/tde/allTypes.json](test-app/src/main/ml-schemas/tde/allTypes.json#L1) |36types,nullable columns,invalid long ignored; schema/type tests |
| [ml-schemas/tde/authors.json](test-app/src/main/ml-schemas/tde/authors.json#L1) | Medical.Authors,9columns,author collection; Optic suite |
| [ml-schemas/tde/no-authors.json](test-app/src/main/ml-schemas/tde/no-authors.json#L1) | Medical.NoAuthors,unmatched context; empty results |
| [ml-schemas-12/tde/json-vector-chunks.json](test-app/src/main/ml-schemas-12/tde/json-vector-chunks.json#L1) | JSON chunks->_vector->384D column; AddEmbeddingsToJsonTest |
| [ml-schemas-12/tde/namespaced-xml-vector-chunks.json](test-app/src/main/ml-schemas-12/tde/namespaced-xml-vector-chunks.json#L1) | Custom sidecar/model namespace->384D column; XML embedding tests |
| [ml-schemas-12/tde/xml-vector-chunks.json](test-app/src/main/ml-schemas-12/tde/xml-vector-chunks.json#L1) | Standard model chunks/vector namespace->384D column; XML embedding tests |
| [ml-modules/options/test-options.xml](test-app/src/main/ml-modules/options/test-options.xml#L1) | citation_id integer range and tripleObject value constraints; document/triple search tests |
| [ml-modules/root/findCustomerUrisViaCitationId.xqy](test-app/src/main/ml-modules/root/findCustomerUrisViaCitationId.xqy#L1) | External URIs JSON array ->other author URIs sharing CitationID; secondary-URI tests |
| [ml-modules/root/getAuthorObjects.sjs](test-app/src/main/ml-modules/root/getAuthorObjects.sjs#L1) |2id/name objects; custom schema read |
| [ml-modules/root/getAuthors.sjs](test-app/src/main/ml-modules/root/getAuthors.sjs#L1) |2string URI results; custom JS invoke |
| [ml-modules/root/getAuthors.xqy](test-app/src/main/ml-modules/root/getAuthors.xqy#L1) |2string URI results; custom XQuery invoke |
| [ml-modules/root/getBatchIds.sjs](test-app/src/main/ml-modules/root/getBatchIds.sjs#L1) | IDs1-5; custom partition tests |
| [ml-modules/root/getForests.sjs](test-app/src/main/ml-modules/root/getForests.sjs#L1) | Current DB forest IDs; partition discovery |
| [ml-modules/root/process-uri.xqy](test-app/src/main/ml-modules/root/process-uri.xqy#L1) | External URI ->hello XML; custom write tests |
| [ml-modules/root/processMultipleObjects.sjs](test-app/src/main/ml-modules/root/processMultipleObjects.sjs#L1) | authors JSON array ->CitationID/LastName URIs; multiple-row custom writes |
| [ml-modules/root/processMultipleUris.sjs](test-app/src/main/ml-modules/root/processMultipleUris.sjs#L1) | Comma-separated LAST_NAMES ->documents; multiple-row custom writes |
| [ml-modules/root/processMultipleUrisCustomDelimiter.sjs](test-app/src/main/ml-modules/root/processMultipleUrisCustomDelimiter.sjs#L1) | Semicolon variant; delimiter option |
| [ml-modules/root/processObject.sjs](test-app/src/main/ml-modules/root/processObject.sjs#L1) | author JSON object ->document; custom-schema writer |
| [ml-modules/root/processUri.sjs](test-app/src/main/ml-modules/root/processUri.sjs#L1) | External URI ->hello JSON; custom writer invoke |
| [ml-modules/transforms/throwError.sjs](test-app/src/main/ml-modules/transforms/throwError.sjs#L1) | Intentional server error; transform failure tests |
| [ml-modules/transforms/toBinary.xqy](test-app/src/main/ml-modules/transforms/toBinary.xqy#L1) | Quoted node->binary; BINARY format/archive/streaming tests |
| [ml-modules/transforms/toText.xqy](test-app/src/main/ml-modules/transforms/toText.xqy#L1) | Quoted node->text; format-preserving archive tests |
| [ml-modules/transforms/transformToXml.xqy](test-app/src/main/ml-modules/transforms/transformToXml.xqy#L1) | MarkLogic basic JSON->XML transform; read/write transforms |
| [ml-modules/transforms/withParams.sjs](test-app/src/main/ml-modules/transforms/withParams.sjs#L1) | Returns content/params/context; parameter forwarding tests |
| [ml-data/collections.properties](test-app/src/main/ml-data/collections.properties#L1) | Preserve root fixtures as test-config |
| [ml-data/permissions.properties](test-app/src/main/ml-data/permissions.properties#L1) | Connector-role read/admin update; seed immutability convention |
| [ml-data/allTypes-data.json](test-app/src/main/ml-data/allTypes-data.json#L1) | Full typed row,sparse row,invalid-long row; schema/read tests |
| [ml-data/author/collections.properties](test-app/src/main/ml-data/author/collections.properties#L1) | test-config+author |
| [ml-data/author/author1.json](test-app/src/main/ml-data/author/author1.json#L1) | Authors seed;CitationID4,LuckyNumber13 |
| [ml-data/author/author2.json](test-app/src/main/ml-data/author/author2.json#L1) | Authors seed;CitationID2,LuckyNumber6 |
| [ml-data/author/author3.json](test-app/src/main/ml-data/author/author3.json#L1) | Authors seed;CitationID5,LuckyNumber15 |
| [ml-data/author/author4.json](test-app/src/main/ml-data/author/author4.json#L1) | Authors seed;CitationID2,LuckyNumber5 |
| [ml-data/author/author5.json](test-app/src/main/ml-data/author/author5.json#L1) | Authors seed;CitationID5,LuckyNumber14 |
| [ml-data/author/author6.json](test-app/src/main/ml-data/author/author6.json#L1) | Authors seed;CitationID3,LuckyNumber12 |
| [ml-data/author/author7.json](test-app/src/main/ml-data/author/author7.json#L1) | Authors seed;CitationID1,LuckyNumber1,base64,true,calendar interval |
| [ml-data/author/author8.json](test-app/src/main/ml-data/author/author8.json#L1) | Authors seed;CitationID2,LuckyNumber7 |
| [ml-data/author/author9.json](test-app/src/main/ml-data/author/author9.json#L1) | Authors seed;CitationID1,LuckyNumber3 |
| [ml-data/author/author10.json](test-app/src/main/ml-data/author/author10.json#L1) | Authors seed;CitationID3,LuckyNumber10 |
| [ml-data/author/author11.json](test-app/src/main/ml-data/author/author11.json#L1) | Authors seed;CitationID3,LuckyNumber11 |
| [ml-data/author/author12.json](test-app/src/main/ml-data/author/author12.json#L1) | Authors seed;CitationID1,LuckyNumber2,false boolean |
| [ml-data/author/author13.json](test-app/src/main/ml-data/author/author13.json#L1) | Authors seed;CitationID1,LuckyNumber4;custom-write exact result |
| [ml-data/author/author14.json](test-app/src/main/ml-data/author/author14.json#L1) | Authors seed;CitationID2,LuckyNumber8 |
| [ml-data/author/author15.json](test-app/src/main/ml-data/author/author15.json#L1) | Authors seed;CitationID3,LuckyNumber9 |
| [ml-data/binary/collections.properties](test-app/src/main/ml-data/binary/collections.properties#L1) | test-config;binary export fixture |
| [ml-data/binary/permissions.properties](test-app/src/main/ml-data/binary/permissions.properties#L1) | Connector read/admin update |
| [ml-data/binary/hello-world.docx](test-app/src/main/ml-data/binary/hello-world.docx) | **metadata-only**;13525bytes,11OOXML entries; document/archive format tests |
| [ml-data/dummy.xml](test-app/src/main/ml-data/dummy.xml#L1) | Deliberately outside author directory; detects overbroad search |
| [ml-data/empty-file.txt](test-app/src/main/ml-data/empty-file.txt) | Empty content; document/archive round-trip tests |
| [ml-data/marklogic-docs/collections.properties](test-app/src/main/ml-data/marklogic-docs/collections.properties#L1) | test-config+marklogic-docs |
| [ml-data/marklogic-docs/array-doc.json](test-app/src/main/ml-data/marklogic-docs/array-doc.json#L1) | Array root,one object; splitter array no-op |
| [ml-data/marklogic-docs/custom-chunks.json](test-app/src/main/ml-data/marklogic-docs/custom-chunks.json#L1) | envelope/my-chunks/wrapper/my-text; custom embedding pointers |
| [ml-data/marklogic-docs/custom-chunks.xml](test-app/src/main/ml-data/marklogic-docs/custom-chunks.xml#L1) |2custom XML chunks; embedding XPath/default-no-match |
| [ml-data/marklogic-docs/has-chunks-already.json](test-app/src/main/ml-data/marklogic-docs/has-chunks-already.json#L1) | Existing scalar chunks field; collision fallback |
| [ml-data/marklogic-docs/has-chunks-already.xml](test-app/src/main/ml-data/marklogic-docs/has-chunks-already.xml#L1) | Existing model:chunks element; collision fallback |
| [ml-data/marklogic-docs/java-client-intro.json](test-app/src/main/ml-data/marklogic-docs/java-client-intro.json#L1) | Text,extra text,mixed array; splitter/embedding/classifier/NUA |
| [ml-data/marklogic-docs/java-client-intro.txt](test-app/src/main/ml-data/marklogic-docs/java-client-intro.txt#L1) | Plain-text counterpart; splitter/embedding sidecars |
| [ml-data/marklogic-docs/java-client-intro.xml](test-app/src/main/ml-data/marklogic-docs/java-client-intro.xml#L1) | Text,nested text,attribute text; XPath and enrichment |
| [ml-data/marklogic-docs/namespaced-custom-chunks.xml](test-app/src/main/ml-data/marklogic-docs/namespaced-custom-chunks.xml#L1) | Custom chunks in org:example; namespace-aware embeddings |
| [ml-data/marklogic-docs/namespaced-java-client-intro.xml](test-app/src/main/ml-data/marklogic-docs/namespaced-java-client-intro.xml#L1) | Intro text in org:example; XPath namespace tests |
| [ml-data/marklogic-docs/small-java-client-intro.xml](test-app/src/main/ml-data/marklogic-docs/small-java-client-intro.xml#L1) | Short text; regex join-delimiter assertions |
| [ml-data/marklogic-docs/xpath2-test.xml](test-app/src/main/ml-data/marklogic-docs/xpath2-test.xml#L1) |4typed/dated documents; disabled XPath2 test |
| [ml-data/other-triples/collections.properties](test-app/src/main/ml-data/other-triples/collections.properties#L1) | other-graph+test-config; graph isolation |
| [ml-data/other-triples/other-taxonomy.xml](test-app/src/main/ml-data/other-triples/other-taxonomy.xml#L1) |8triples with changed label/direction; must not leak into selected graph |
| [ml-data/pretty-print/collections.properties](test-app/src/main/ml-data/pretty-print/collections.properties#L1) | test-config+pretty-print |
| [ml-data/pretty-print/doc1.xml](test-app/src/main/ml-data/pretty-print/doc1.xml#L1) | XML declaration/compact body; pretty-print tests |
| [ml-data/pretty-print/doc2.json](test-app/src/main/ml-data/pretty-print/doc2.json#L1) | Small JSON; exact whitespace output |
| [ml-data/triples/collections.properties](test-app/src/main/ml-data/triples/collections.properties#L1) | example graph+test-config |
| [ml-data/triples/mini-taxonomy.xml](test-app/src/main/ml-data/triples/mini-taxonomy.xml#L1) |8MarkLogic triple XML statements; read/export RDF tests |
| [ml-data/utf8-sample.json](test-app/src/main/ml-data/utf8-sample.json#L1) | Latin/CJK text; encoding/archive metadata tests |
| [ml-data/utf8-sample.xml](test-app/src/main/ml-data/utf8-sample.xml#L1) | Latin/CJK text; XML encoding/pretty-print escape tests |

### Examples: purpose and per-file ledger

These are independent demonstration builds, not automated tests. The Java
dependency example reads the employee view and prints filtered rows. The
entity-aggregation examples use Spark JDBC and nested `collect_list(struct)`
to assemble customer/rental/payment documents, then write to MarkLogic.
Their documented599/10document outcomes were **not verified by execution**.
The getting-started notebook has five code cells, null execution counts and
empty outputs; it demonstrates reads, pushdowns, pivot/plot and writes but
contains no assertions.

**Version caveat:** Java examples use connector3.0.0 with Spark4.2.0, while the
notebook names3.1.0 and this checkout builds3.2-SNAPSHOT. The aggregation README
still says Java11. Getting-started deployment uses Flux1.4.0, Jackson2.15.2 and
ml-gradle6.1.0 in its separate build, not the root build's dependency baseline.
This is useful teaching material, not evidence that all those combinations
currently execute successfully.

All text rows below are **read-in-full** (literal configuration password
values withheld); M explicitly means metadata-only. Empty settings files were
opened and verified empty. The ignored `.DS_Store` is not part of the45-file
baseline.

| File | Role/status |
| --- | --- |
| [getting-started/README.md](examples/getting-started/README.md#L1) | Points to published getting-started guide |
| [getting-started/.gitignore](examples/getting-started/.gitignore#L1) | Build/local credentials/venv/downloaded connector exclusions |
| [getting-started/build.gradle](examples/getting-started/build.gradle#L1) | Deploys app,then Flux-imports employee ZIP; standalone dependencies |
| [getting-started/settings.gradle](examples/getting-started/settings.gradle) | Empty independent Gradle settings |
| [getting-started/gradle.properties](examples/getting-started/gradle.properties#L1) | App name,localhost8003,admin deployment identity,JVM open;password withheld |
| [getting-started/docker-compose.yml](examples/getting-started/docker-compose.yml#L1) | Latest MarkLogic amd64,ports8000-8003,log mount;password withheld |
| [getting-started/gradlew](examples/getting-started/gradlew#L1) | POSIX wrapper;not executed |
| [getting-started/gradlew.bat](examples/getting-started/gradlew.bat#L1) | Windows wrapper;not executed |
| [getting-started/wrapper properties](examples/getting-started/gradle/wrapper/gradle-wrapper.properties#L1) | Gradle8.14.3,URL validation,10second network timeout |
| [getting-started/wrapper JAR](examples/getting-started/gradle/wrapper/gradle-wrapper.jar) | M;33entries,43764bytes,manifest |
| [getting-started/notebook](examples/getting-started/marklogic-spark-getting-started.ipynb#L1) | Five unexecuted demo cells;local session,employee query,aggregate/pivot/plot/write;credential URI not reproduced |
| [getting-started/100-employees.csv](examples/getting-started/data/csv-files/100-employees.csv#L1) |100two-name-field records;CSV import example |
| [getting-started/employees.xml](examples/getting-started/data/employees.xml#L1) |3employees,one nested,default namespace;aggregate XML example |
| [getting-started/employees.zip](examples/getting-started/data/employees.zip) | M;1000JSON documents plus2directories;deployment input;payload not inspected |
| [getting-started/quads.trig](examples/getting-started/data/quads.trig#L1) |16quads across3named+default graphs;RDF example |
| [getting-started/taxonomy.xml](examples/getting-started/data/taxonomy.xml#L1) |8RDF/XML triples;RDF example |
| [getting-started/content DB](examples/getting-started/src/main/ml-config/databases/content-database.json#L1) | Content/schema DB placeholders |
| [getting-started/schemas DB](examples/getting-started/src/main/ml-config/databases/schemas-database.json#L1) | Schemas DB placeholder |
| [getting-started/role](examples/getting-started/src/main/ml-config/security/roles/spark-example-role.json#L1) | REST read/write/extension and eval/invoke privileges |
| [getting-started/user](examples/getting-started/src/main/ml-config/security/users/spark-example-user.json#L1) | Example role+qconsole;password withheld |
| [getting-started/process-uri.sjs](examples/getting-started/src/main/ml-modules/root/process-uri.sjs#L1) | Logs external URI;demonstration only |
| [getting-started/read-custom-schema.sjs](examples/getting-started/src/main/ml-modules/root/read-custom-schema.sjs#L1) | Two id/name objects |
| [getting-started/read.sjs](examples/getting-started/src/main/ml-modules/root/read.sjs#L1) | Sequence1-5 |
| [getting-started/employee TDE](examples/getting-started/src/main/ml-schemas/tde/employee.json#L1) | Sparse example.employee view,23nullable columns,invalid values ignored,raw point |
| [entity-aggregation/README.md](examples/entity-aggregation/README.md#L1) | Docker/Postgres sample restoration and two nested aggregation walkthroughs;no commands run |
| [entity-aggregation/.gitignore](examples/entity-aggregation/.gitignore#L1) | Build/local overrides |
| [entity-aggregation/build.gradle](examples/entity-aggregation/build.gradle#L1) | Spark4.2,connector3.0,Postgres42.7.8,two JavaExec tasks |
| [entity-aggregation/settings.gradle](examples/entity-aggregation/settings.gradle) | Empty independent settings |
| [entity-aggregation/docker-compose.yml](examples/entity-aggregation/docker-compose.yml#L1) | MarkLogic/Postgres/pgAdmin services;demo credentials withheld |
| [entity-aggregation/Postgres ignore](examples/entity-aggregation/docker/postgres/.gitignore#L1) | Excludes externally downloaded dvdrental.tar;not downloaded |
| [entity-aggregation/gradlew](examples/entity-aggregation/gradlew#L1) | POSIX wrapper;not executed |
| [entity-aggregation/gradlew.bat](examples/entity-aggregation/gradlew.bat#L1) | Windows wrapper;not executed |
| [entity-aggregation/wrapper properties](examples/entity-aggregation/gradle/wrapper/gradle-wrapper.properties#L1) | Gradle8.14.3 |
| [entity-aggregation/wrapper JAR](examples/entity-aggregation/gradle/wrapper/gradle-wrapper.jar) | M;33entries,43764bytes,manifest |
| [ImportCustomers.java](examples/entity-aggregation/src/main/java/org/example/ImportCustomers.java#L1) | JDBC customer/rental inner join,group customer,nested rentals,template URI write;no assertions |
| [ImportCustomersWithRentalsAndPayments.java](examples/entity-aggregation/src/main/java/org/example/ImportCustomersWithRentalsAndPayments.java#L1) | JDBC customer/rental/payment join,customer IDs180-189,double grouping;no assertions |
| [entity-aggregation/log4j2.properties](examples/entity-aggregation/src/main/resources/log4j2.properties#L1) | Console logger,Spark WARN,Hadoop ERROR |
| [java-dependency/README.md](examples/java-dependency/README.md#L1) | Java dependency demo;published setup link |
| [java-dependency/build.gradle](examples/java-dependency/build.gradle#L1) | Spark4.2,connector3.0,runApp export argument |
| [java-dependency/settings.gradle](examples/java-dependency/settings.gradle) | Empty independent settings |
| [java-dependency/gradlew](examples/java-dependency/gradlew#L1) | POSIX wrapper;not executed |
| [java-dependency/gradlew.bat](examples/java-dependency/gradlew.bat#L1) | Windows wrapper;not executed |
| [java-dependency/wrapper properties](examples/java-dependency/gradle/wrapper/gradle-wrapper.properties#L1) | Gradle8.14.3 |
| [java-dependency/wrapper JAR](examples/java-dependency/gradle/wrapper/gradle-wrapper.jar) | M;33entries,43764bytes,manifest |
| [App.java](examples/java-dependency/src/main/java/org/example/App.java#L1) | Reads example.employee,filters City,prints rows/count,closes session;no assertions |

### Final reconciliation

- Rediscovery matched all 603 baseline files, each with an individual table
  record. The report is additional output, not a reviewed input.
- All 183 production Java files and all 147 test Java files have individual
  records; the Python manual program is separately recorded.
- All 176 option declarations match the reference by constant name and exact
  key: 175 public constants and one private naming prefix. Dynamic suffix
  notation is distinguished from the literal declared prefix.
- Review totals are 548 text reviews, 54 metadata-only inspections and one
  protected exclusion. No required text remains partially reviewed.
- All 14 numbered sections are present. Local file targets and line anchors
  across 430 files resolve; code fences are balanced.
- Final Git inspection found no tracked or staged changes. The pre-existing
  untracked configuration directory was preserved; this report is the only
  repository file added by this analysis.

### Commands actually run

- `git --no-pager status --short --branch`.
- `git --no-pager diff --stat` and `git --no-pager diff --cached --stat`.
- Read-only `git ls-files --cached --others --exclude-standard -z`, invoked
  through Python to deduplicate names, exclude generated paths, count files and
  inspect file sizes/existence.
- File/directory reads and file discovery tools.
- Read-only size/type/line-count inspection, archive entry/header inspection and
  Latin-1 decoding; binary/compressed payloads were not executed or extracted.
- Python standard-library inspection of metadata and structured text; report
  reconciliation verified603 baseline paths,183 production ledger rows and176
  exact option keys. Local targets and430 files' line anchors were checked
  without printing configuration values. These are documentation integrity
  checks,not project tests.

### Commands merely recommended

All Docker/deployment/Gradle/PySpark/spark-submit commands in section4 and the
selected test commands in section8 are recommendations only. The standalone
example launch/deploy/import procedures were read,not run. No Gradle, Docker,
Spark, MarkLogic, project test, dependency installation or remote-service
command has been run.

**Static analysis only; tests were not run.**
