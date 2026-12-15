Compatibility

* Spark compatibility: Updated the Spark baseline to version 4.2.1. The connector requires Apache Spark 4.2.0 or higher.
* MarkLogic Java Client: Updated the MarkLogic Java Client to 8.2.1.

Configuration

* Hashed URI template values: Added `spark.marklogic.write.uriTemplate.hashValues` to hash each URI template value with SHA-256, keeping sensitive values out of document URIs.
* Sidecar chunk metadata: Added `spark.marklogic.write.splitter.sidecar.inheritCollections` and `spark.marklogic.write.splitter.sidecar.inheritPermissions` so that sidecar chunk documents inherit the collections and permissions of their source document.

Security Improvements

* Path traversal protection: Document URIs containing a `..` path segment are now rejected when documents are written to files, preventing files from being written outside the output path.
* Safer MLCP archive parsing: DOCTYPE declarations in MLCP archive metadata are now rejected to reduce XXE risk.
* Dependency updates: Updated several dependencies with known vulnerabilities, including Jackson, Netty, lz4-java, Thrift, Tika, LangChain4j and OpenNLP.
