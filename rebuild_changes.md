# Changes that need a build: Spark connector 3.2.0 docs

This branch (`feature/3.2.0-docs`) holds docs edits that were made on a machine that cannot build the connector,
because it has no access to the internal Artifactory. The items below need a machine that can build.

**Remove this file before the branch is merged.** It is in a commit of its own so that the commit can be dropped.

## What is already on this branch

Commit "Update version references in docs and examples to 3.2.0":

- `docs/getting-started/jupyter.md`, `docs/getting-started/pyspark.md`, `docs/getting-started/setup.md` and
  `examples/getting-started/marklogic-spark-getting-started.ipynb` now refer to 3.2.0. On `develop` they referred to
  3.1.0, while `master` refers to 3.1.2.

None of this was rendered or built.

## 1. Render the docs site (needs Ruby and Jekyll)

    cd docs
    bundle exec jekyll serve

Check the three getting-started pages.

## 2. Release steps that this branch does not do

These were part of earlier release preparation and are not docs edits.

- `gradle.properties`: `version=3.2-SNAPSHOT` has to become `3.2.0`.
- `marklogic-spark-connector/build.gradle`: `implementation "com.marklogic:marklogic-client-api:8.3-SNAPSHOT"` has to
  become the released Java Client version. The release notes say 8.3.0; correct them if the number differs.
- `CONTRIBUTING.md` names `marklogic-spark-connector-3.2-SNAPSHOT.jar` in four commands. The 3.1.2 release changed
  these to the release version on the release branch.
- `NOTICE.txt` and `sbom.spdx.json` were regenerated for earlier releases. Dependencies that changed since 3.1.2:
  Spark 4.2.1, Tika 3.3.3, Jackson 2.21.8, Netty 4.2.20.Final, lz4-java 1.12.1, Thrift 0.25.0, LangChain4j 1.21.0,
  MarkLogic Java Client 8.3.
- The getting-started zip that `docs/getting-started/setup.md` now names is built by:

      ./gradlew gettingStartedZip

  It writes `marklogic-spark-connector/build/marklogic-spark-getting-started-<version>.zip`, so run it once the
  version is `3.2.0`, and attach the zip to the GitHub release.

## 3. Check after the release is published

- The docs and the notebook name `marklogic-spark-connector-3.2.0.jar`, which exists once the release is published.
- `examples/entity-aggregation/build.gradle` and `examples/java-dependency/build.gradle` depend on connector 3.0.0, on
  `master` as well. They were left as they are; bump them if the examples should use 3.2.0.

## Not covered by the connector docs

The docs have no pages for the classifier, incremental write, write listeners or writing files, so these changes since
3.1.2 are documented only in Flux:

- `spark.marklogic.write.classifier.skipDocument`
- `spark.marklogic.write.incremental.sourceUriKeyName`
- `spark.marklogic.write.files.listener.*` and `com.marklogic.spark.api.FileWriteListener`
- The rejection of document URIs with a `..` path segment when writing files
- The reporting of a failure to finish writing a file
