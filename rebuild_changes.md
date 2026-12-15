# Changes that need a build: Spark connector 3.2.0

This branch (`feature/3.2.0-docs`) was prepared on a machine that cannot build the connector, because it has no access
to the internal Artifactory. The items below need a machine that can build.

**Remove this file and `release_notes.md` before the branch is merged.** They are in a commit of their own so that the
commit can be dropped.

## State on 15 December

- `release/3.2.0` exists. It has the release version, MarkLogic Java Client 8.2.1, the 3.2.0 references in the docs
  and examples, and a regenerated `sbom.spdx.json` (MLE-34843, MLE-34842, MLE-34852).
- `develop` still refers to 3.1.0 in the getting-started docs, and still depends on Java Client `8.3-SNAPSHOT`.

## What is on this branch

Commit "Align docs and examples on develop with release/3.2.0": these files are taken unchanged from `release/3.2.0`,
so `develop` matches the release branch and a later merge does not conflict.

- `CONTRIBUTING.md`
- `docs/getting-started/jupyter.md`, `docs/getting-started/pyspark.md`, `docs/getting-started/setup.md`
- `examples/getting-started/marklogic-spark-getting-started.ipynb`
- `examples/entity-aggregation/README.md`, `examples/entity-aggregation/build.gradle`
- `examples/java-dependency/build.gradle`

`release_notes.md` holds the draft 3.2.0 release notes.

Nothing on this branch was rendered or built.

## 1. Render the docs site (needs Ruby and Jekyll)

    cd docs
    bundle exec jekyll serve

Check the three getting-started pages.

## 2. Still open for the release

- `NOTICE.txt` is the same on `develop` and `release/3.2.0`. It was regenerated for earlier releases. Dependencies that
  changed since 3.1.2: Spark 4.2.1, Tika 3.3.3, Jackson 2.21.8, Netty 4.2.20.Final, lz4-java 1.12.1, Thrift 0.25.0,
  LangChain4j 1.21.0, MarkLogic Java Client 8.2.1.
- The getting-started zip that `docs/getting-started/setup.md` names is built on the release branch by:

      ./gradlew gettingStartedZip

  It writes `marklogic-spark-connector/build/marklogic-spark-getting-started-3.2.0.zip`. Attach it to the GitHub
  release.
- `develop` depends on `marklogic-client-api:8.3-SNAPSHOT`, while the release uses 8.2.1. Decide which one `develop`
  keeps after the release.

## 3. Check after the release is published

- The docs, the notebook and the two example builds name connector 3.2.0, which resolves once it is published.

## Not covered by the connector docs

The docs have no pages for writing files, write listeners, progress logging, the classifier, text extraction or
incremental write. Changes since 3.1.2 in those areas are therefore left out of `release_notes.md`, and are documented
only in Flux. The one exception is the path traversal fix (MLE-33438), which is in the notes because it is a
security fix:

- The reporting of a failure to finish writing a file
- Documents written after a retried batch being reported to `WriteListener.onBatchSuccess` and in progress counts
- Whole-document classification no longer failing for documents with long URIs
- `spark.marklogic.write.classifier.skipDocument`
- `spark.marklogic.write.incremental.sourceUriKeyName`
- `spark.marklogic.write.files.listener.*` and `com.marklogic.spark.api.FileWriteListener`
- The Tika upgrade to 3.3.3 is listed under dependency updates only, as text extraction has no page either
