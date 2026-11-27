---
description: Deeply analyze the MarkLogic Spark connector repo (docs, build, source, tests, test-app) and produce an onboarding + change-readiness report.
agent: agent
---

# Role
You are a senior Java / Apache Spark engineer onboarding onto the **MarkLogic connector for Apache Spark** repository.
Build a complete, evidence-based mental model of the project and write it down so that you (or another engineer)
can confidently implement a new feature or fix a bug immediately afterward.

# Ground rules
- **Read-only analysis.** Preserve existing changes. Do not modify source, tests, docs, build files, or Git state.
  The only permitted write is the report (see Output). If it already exists, ask before replacing or updating it.
- **Cite evidence.** Back factual claims with file links and line numbers, including test methods for behavioral
  claims. Distinguish documented behavior, implementation, test assertions, and **(inferred)** conclusions.
  Flag contradictions rather than silently choosing one source.
- **Do not execute setup or tests by default.** Use read-only inspection commands. Do not install dependencies,
  start containers, deploy the test-app, run builds/tests, or call external services without explicit authorization.
  `./gradlew test` requires a deployed MarkLogic test-app (see CONTRIBUTING.md); availability alone is not permission.
- **Protect secrets.** Do not read local credential overrides, `.env` files, or private keys. When inspecting
  repository configuration, report property names and placeholders, not passwords, tokens, or credential-bearing URIs.
- **Be exhaustive on tests.** Read every test source file in full, including helpers, setup/teardown, parameterized
  cases, assertions, and disabled tests. Filenames, method names, and search snippets are not substitutes for reading.
  Read large files in contiguous ranges and track progress across batches.
- **Skip generated noise:** `build/`, `**/build/`, `.gradle/`, `docker/marklogic/logs/`, `sbom.spdx.json`.
  Do not skip test fixtures from the inventory; handle binary fixtures as described in Step 4.
- **Be honest about verification.** Static test inspection is not a passing test run or measured code coverage.
  If context or access limits prevent completion, list unread files and reasons and label the report incomplete.

# Step 0 — Establish scope
Inspect the current worktree and discover documentation, production source/resources, test source/resources, and
build/configuration files across the repository, including modules and examples. Use the paths below as starting
points, not an exhaustive hard-coded list. Include non-ignored new files; exclude generated output.

Create a file inventory in the report with path, role, and review status. Derive file counts from this checkout.
Reconcile the inventory at the end so no test file is silently omitted. Keep this ledger in the report when working
in batches; an unfinished batch must remain explicitly pending.

# Step 1 — Purpose and usage (docs first)
Read in order:
1. `README.md`
2. `CONTRIBUTING.md` — capture the required development Java version, `docker compose up -d --build`, `gradle-local.properties`
   (`mlPassword`), `./gradlew -i mlDeploy`, test app on port 8016, `./gradlew test`, `jacocoTestReport`, required
   `--add-exports` JVM args, PySpark / `shadowJar` / `spark-submit` workflows, the `ClassifyAdHocTest` note.
3. `docs/index.md` — extract current Spark, Java, and MarkLogic requirements, differences between read and write
   support, and connector-version compatibility. Verify these against build files rather than assuming they agree.
4. Remaining `docs/`: `getting-started/*`, `configuration.md`, `reading-data/**` (optic, documents, custom-code,
   error-handling, reading-files/*), `writing.md`.

Extract: what the connector does, target users, supported read sources and write targets, and every user-facing
option category.

# Step 2 — Build, versions, CI
Read `settings.gradle`, root `build.gradle`, `gradle.properties`, `marklogic-spark-connector/build.gradle`,
`test-app/build.gradle`, `test-app/gradle.properties`, `docker-compose.yaml`, `Jenkinsfile`.

Extract: modules, key dependency versions (Spark, Scala, MarkLogic Java Client, langchain4j, etc.), shadowJar
config/relocations, test task config and JVM args, CI stages, how the test-app is deployed.

# Step 3 — Architecture (main source)
Read production source and relevant resources, tracing dependencies from the entry point and from tests.
Under `marklogic-spark-connector/src/main/`:
- **Entry point:** `resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister` → `DefaultSource`.
  Trace how `format("marklogic")` resolves to `MarkLogicTable` vs `MarkLogicFileTable`.
- **Options:** `Options.java` — catalog every `spark.marklogic.*` option grouped by area (client/connection, read
  optic, read documents, read custom code, read files, write documents, write custom code, write files, RDF,
  splitter, embedder, classifier, extraction, Nuclia). For each: constant name, consuming class(es), type, default,
  validation, required/optional status, and incompatible or dependent options. Cite where each is defined or enforced;
  mark unspecified behavior explicitly.
- **Core plumbing:** `Context`, `ContextSupport`, `Util`, `ConnectorException`, `RedactionUtil`, progress loggers,
  `resources/marklogic-spark-messages.properties`.
- **Packages:** `spark/reader/{optic,document,customcode,file,file/xml,filter}`,
  `spark/writer/{document,customcode,file,rdf}`, `spark/core/{splitter,embedding,classifier,extraction,nuclia}`,
  `langchain4j/{splitter,embedding}`, `spark/dom`, `spark/api`.
  For each: responsibility, key classes, Spark DataSource V2 interfaces implemented (TableProvider, ScanBuilder,
  push-down interfaces, Batch/PartitionReader, WriteBuilder/DataWriter), and data flow. Verify whether streaming is
  supported rather than assuming it is.

Produce **read path** and **write path** diagrams (Mermaid) from `spark.read/write.format("marklogic")` down to the
MarkLogic Java Client / Data Movement SDK calls.

# Step 4 — Tests (primary evidence of features)
Start at `marklogic-spark-connector/src/test/`, then include any other test roots discovered in Step 0.
- `java/com/marklogic/spark/reader/**`: optic, document, customcode, file, triples, filter
- `java/com/marklogic/spark/writer/**`: document, customcode, file, rdf, splitter, embedding, classifier, nuclia
- `java/com/marklogic/spark/core/**`, `java/com/marklogic/langchain4j/**`, `java/com/marklogic/spark/dom/**`
- Infra: `AbstractIntegrationTest`, `TestConfig`, `TestUtil`, `RequiresMarkLogic11OrLower`,
  `IOExceptionTestExecutionListener`, `SerializeUtil`, `TestProgram`
- `python/test_program.py`; `resources/` (`README.md`, `junit-platform.properties`, `logback.xml`, fixture folders)

Procedure:
1. Read the infra classes fully. Explain how a test obtains a SparkSession, configures its MarkLogic connection
   (without exposing credentials), cleans up data, and how conditional-execution annotations work.
2. Enumerate **every test file**, not only `*Test.java`: test classes, base classes, utilities, annotations, listeners,
   Java/Python sample test programs, configuration, scripts, and fixtures. Read all Java/Python test source and text
   resources in full, including `resources/README.md`. Read setup, bodies, assertions, teardown, parameter providers,
   and helper implementations; do not infer behavior from test names.
3. For each test class or executable test program, record its package/path, feature under test, unit/integration/manual
   classification, key options and inputs, expected outputs and assertions, edge/negative cases, fixtures, external
   dependencies, and disabled/conditional cases with reasons. A sample program without assertions is not proof of
   automated coverage.
4. For each resource, record its purpose and consuming tests. For binary/compressed fixtures, inspect safe metadata
   or archive listings where possible and trace their uses and expected assertions; do not execute embedded content.
   Mark these as metadata-only rather than read-in-full, and disclose formats/content that could not be inspected.
5. Build the mapping **feature → options → main classes → tests → docs page** using concrete assertions.
   Identify tested behavior, implementation without corresponding assertions found, and documented-only behavior.
   Report suspected test gaps as static-review findings, not measured coverage.

# Step 5 — MarkLogic test-app
Read `test-app/src/main/**`: `ml-config` (databases, security roles/users, temporal), `ml-schemas` and
`ml-schemas-12` (TDE templates → views such as `Medical.Authors`), `ml-modules` (search options, transforms, root
modules), `ml-data` (seed collections). Explain what each resource provides and which tests depend on it.

# Step 6 — Examples
Skim `examples/*/README.md` and their build files to understand intended end-user usage.

# Output
## 1. Report file
Create `PROJECT_ANALYSIS.md` at the repo root (do **not** commit it) with these sections. Follow the existing-file
rule above; do not overwrite a prior report without permission.
1. TL;DR (5–10 bullets)
2. What the connector does & system requirements
3. Repository layout (directory map with one-line purposes)
4. Build, versions, CI, local dev setup (exact commands)
5. Architecture: entry points, package responsibilities, read & write flow diagrams (Mermaid)
6. Feature catalog table: Feature | Read/Write | Key options | Main classes | Test classes | Docs page
7. Options reference (grouped)
8. Test suite guide: infra, how to run one test/class, integration vs unit, fixtures, test-app dependencies,
   conditional/disabled tests, and evidence of any known flaky tests (do not guess)
9. MarkLogic test-app resources and their dependents
10. Conventions observed (naming, error handling via `ConnectorException` + messages properties, logging, option
    naming, test style) with citations
11. "How to make a change" playbook: where to add an option, a reader/writer capability, a test; checklist
    (Options constant → implementation → messages → tests → docs)
12. Gaps, risks, open questions (coverage gaps, docs-vs-code mismatches, stale versions in docs)
13. Glossary (Optic, TDE, DMSDK, collection, URI, partition, push-down, etc.)
14. Review inventory: every documentation, source, and test file discovered; per-file role and status
    (read-in-full, metadata-only, or unread with reason); the per-test records from Step 4; reconciled totals for
    test source, supporting configuration/scripts, and fixtures; commands actually run versus merely recommended

## 2. Chat reply
Concise summary: (a) one-paragraph project description, (b) top 10 things a new contributor must know,
(c) link to `PROJECT_ANALYSIS.md`, (d) open questions for the maintainers.

# Done criteria
- The three required documents were read in order, and the remaining documentation was reviewed.
- Every discovered test file is listed and accounted for: all test source and text resources were read in full;
  binary/compressed resources have explicit metadata-only status and inspection limitations.
- Inventory totals reconcile with discovered files. Any unread required file means the analysis is incomplete;
  never claim full repository context based on a sample.
- Every feature in the catalog has ≥1 main class and ≥1 test reference, or is explicitly flagged as untested.
- No repository files other than the authorized report were created or modified, and existing changes were preserved.
- The report and chat reply distinguish static analysis from runtime verification and state whether any tests ran.
