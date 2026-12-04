/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.writer;

import com.marklogic.spark.ConnectorException;
import com.marklogic.spark.Options;
import com.marklogic.spark.Util;
import com.marklogic.spark.writer.file.FailingFileSystem;
import nl.altindag.log.LogCaptor;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import scala.collection.Seq;
import scala.jdk.javaapi.CollectionConverters;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WriteArchiveOfFailedDocumentsTest extends AbstractWriteTest {

    @Test
    void happyPath(@TempDir Path tempDir) {
        CommitResultsTestConsumer.reset();

        SparkSession session = newSparkSession();

        defaultWrite(session.read().format(CONNECTOR_IDENTIFIER)
            .load("src/test/resources/mixed-files")
            .repartition(1) // Forces a single partition writer and thus a single archive file being written.
            .write().format(CONNECTOR_IDENTIFIER)
            .option(Options.WRITE_COLLECTIONS, "partial-batch")
            .option(Options.WRITE_URI_SUFFIX, ".json")
            .option(Options.WRITE_ABORT_ON_FAILURE, false)
            .option(Options.WRITE_URI_REPLACE, ".*/mixed-files,''")
            .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, tempDir.toFile().getAbsolutePath())
            .option(Options.WRITE_LISTENER_CLASS_NAME, "com.marklogic.spark.writer.CommitResultsTestConsumer")
            .option(Options.WRITE_LISTENER_MAX_FAILED_DOCUMENTS, 5)
        );

        assertCollectionSize("Only the JSON document should have succeeded; error messages should have been logged " +
            "for the other 3 documents.", "partial-batch", 1);
        assertEquals(1, CommitResultsTestConsumer.successCount.get());
        assertEquals(3, CommitResultsTestConsumer.failureCount.get());

        assertEquals(3, CommitResultsTestConsumer.failedDocuments.size(),
            "The onWriteCommit method should have captured the 3 failures and their URIs.");
        Set<String> failedUris = CommitResultsTestConsumer.failedDocuments.keySet();
        Stream.of("/hello.txt.json", "/hello.xml.json", "/hello2.txt.gz.json").forEach(uri ->
            assertTrue(failedUris.contains(uri), "Expected failed URI not found: " + uri + "; URIs: " + failedUris));

        // Read the archive file back in and verify the contents.
        List<Row> rows = session.read().format(CONNECTOR_IDENTIFIER)
            .option(Options.READ_FILES_TYPE, "archive")
            .load(tempDir.toFile().getAbsolutePath())
            .sort(new Column("URI"))
            .collectAsList();
        verifyArchiveRows(rows);
    }

    @Test
    void noFailures(@TempDir Path tempDir) {
        newWriter(1)
            .option(Options.WRITE_ABORT_ON_FAILURE, false)
            .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, tempDir.toFile().getAbsolutePath())
            .save();

        assertCollectionSize("This test is for manual inspection of the logs to ensure that no message is " +
                "logged indicating that an archive file of failed documents was written when there are no errors.",
            COLLECTION, 200);
    }

    @Test
    void multiplePartitions(@TempDir Path tempDir) {
        defaultWrite(newSparkSession().read().format(CONNECTOR_IDENTIFIER)
            .load("src/test/resources/mixed-files")
            .write().format(CONNECTOR_IDENTIFIER)
            .option(Options.WRITE_URI_SUFFIX, ".json")
            .option(Options.WRITE_ABORT_ON_FAILURE, false)
            .option(Options.WRITE_COLLECTIONS, "multiple-partitions")
            .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, tempDir.toFile().getAbsolutePath())
        );

        File[] archiveFiles = tempDir.toFile().listFiles();
        assertEquals(3, archiveFiles.length, "Each file is read and thus written via a separate partition. We " +
            "expect 3 files then, 1 for each failed file. We should not get a 4th file for the partition that was " +
            "able to write a file as a JSON document successfully.");
        assertCollectionSize("multiple-partitions", 1);
    }

    @Test
    void invalidArchivePath() {
        ConnectorException ex = assertThrowsConnectorException(() -> defaultWrite(newSparkSession().read().format(CONNECTOR_IDENTIFIER)
            .load("src/test/resources/mixed-files")
            .repartition(1)
            .write().format(CONNECTOR_IDENTIFIER)
            .option(Options.WRITE_URI_SUFFIX, ".json")
            .option(Options.WRITE_ABORT_ON_FAILURE, false)
            .option(Options.WRITE_COLLECTIONS, "should-be-empty")
            .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, "/invalid/path/doesnt/exist")
        ));

        String message = ex.getMessage();
        assertTrue(message.startsWith("Unable to write failed documents to archive file at /invalid/path/doesnt/exist"),
            "The write should have failed because the connector could not write an archive file to the invalid path. " +
                "To avoid creating empty zip files, we don't try to create a zip file right away. The downside of " +
                "this is that we don't 'fail fast' - i.e. we don't know that the path is invalid until a document " +
                "fails to be written, and then we get an error when trying to write that document to an archive " +
                "zip file. However, this scenario seems rare - a user can be expected to typically provide a valid " +
                "path for their archive files. The rarity of that seems acceptable in favor of never creating empty " +
                "zip files, which seems more annoying for a user to deal with. Actual error: " + message);
    }

    @Test
    void multipleFailedBatches(@TempDir Path tempDir) {
        newSparkSession().read().format("json")
            .option("multiLine", true)
            .load("src/test/resources/500-employees.json")
            .repartition(4)
            .write().format(CONNECTOR_IDENTIFIER)
            .option(Options.CLIENT_URI, makeClientUri())
            .option(Options.WRITE_COLLECTIONS, "partial-batch")
            .option(Options.WRITE_URI_SUFFIX, ".xml")
            .option(Options.WRITE_ABORT_ON_FAILURE, false)
            .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, tempDir.toFile().getAbsolutePath())
            .option(Options.WRITE_PERMISSIONS, DEFAULT_PERMISSIONS)
            .mode(SaveMode.Append)
            .save();

        assertCollectionSize("partial-batch", 0);
        assertEquals(4, tempDir.toFile().listFiles().length, "Expecting 1 archive for each of the 4 partition writers.");

        long count = newSparkSession().read().format(CONNECTOR_IDENTIFIER)
            .option(Options.READ_FILES_TYPE, "archive")
            .load(tempDir.toFile().getAbsolutePath())
            .count();

        assertEquals(500, count,
            "All 500 employee docs should have failed since we tried to write them as XML documents. All 500 " +
                "should have been written to 4 separate archive files.");
    }

    @Test
    void archiveCloseFailureFailsTask(@TempDir Path tempDir) {
        FailingFileSystem.failOnClose = true;
        try {
            SparkSession session = newSparkSession();
            FailingFileSystem.register(session.sparkContext().hadoopConfiguration());

            Exception ex = assertThrows(Exception.class, () -> defaultWrite(session.read().format(CONNECTOR_IDENTIFIER)
                .load("src/test/resources/mixed-files")
                .repartition(1)
                .write().format(CONNECTOR_IDENTIFIER)
                .option(Options.WRITE_URI_SUFFIX, ".json")
                .option(Options.WRITE_ABORT_ON_FAILURE, false)
                .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, FailingFileSystem.toPath(tempDir))
            ));

            String stackTrace = ExceptionUtils.getStackTrace(ex);
            assertTrue(stackTrace.contains("Unable to finish writing zip file"), stackTrace);
            assertTrue(stackTrace.contains(FailingFileSystem.FAILURE_MESSAGE), stackTrace);
        } finally {
            FailingFileSystem.failOnClose = false;
        }
    }

    @Test
    void failedDocumentWithPathTraversalInUri(@TempDir Path tempDir) {
        CommitResultsTestConsumer.reset();

        SparkSession session = newSparkSession();

        try (LogCaptor logCaptor = LogCaptor.forName(Util.MAIN_LOGGER.getName())) {
            defaultWrite(session.read().format(CONNECTOR_IDENTIFIER)
                .load("src/test/resources/mixed-files")
                .repartition(1)
                .write().format(CONNECTOR_IDENTIFIER)
                .option(Options.WRITE_COLLECTIONS, "partial-batch")
                .option(Options.WRITE_URI_SUFFIX, ".json")
                .option(Options.WRITE_ABORT_ON_FAILURE, false)
                // Gives one of the three documents that will fail a URI with a ".." segment.
                .option(Options.WRITE_URI_REPLACE, ".*/mixed-files/hello.xml,'/a/../hello.xml',.*/mixed-files,''")
                .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, tempDir.toFile().getAbsolutePath())
                .option(Options.WRITE_LISTENER_CLASS_NAME, "com.marklogic.spark.writer.CommitResultsTestConsumer")
                .option(Options.WRITE_LISTENER_MAX_FAILED_DOCUMENTS, 5)
            );

            assertTrue(logCaptor.getInfoLogs().stream().anyMatch(log -> log.startsWith("Wrote failed documents to archive file at")),
                "The archive file should be reported, as two failed documents were written to it; logs: " + logCaptor.getInfoLogs());
        }

        assertCollectionSize("The job should not fail because of the URI with a '..' segment, as the user chose to " +
            "not abort on a failure. The JSON document should have been written.", "partial-batch", 1);
        assertEquals(3, CommitResultsTestConsumer.failureCount.get(),
            "The document with a '..' segment in its URI must still be reported as a failed document.");
        Set<String> failedUris = CommitResultsTestConsumer.failedDocuments.keySet();
        assertTrue(failedUris.contains("/a/../hello.xml.json"), "Unexpected failed URIs: " + failedUris);

        List<Row> rows = session.read().format(CONNECTOR_IDENTIFIER)
            .option(Options.READ_FILES_TYPE, "archive")
            .load(tempDir.toFile().getAbsolutePath())
            .sort(new Column("URI"))
            .collectAsList();

        assertEquals(2, rows.size(), "The document with a '..' segment in its URI should have been left out of the " +
            "archive, as its URI is not allowed as a zip entry name. The other 2 failed documents should be present.");
        assertTrue(rows.get(0).getString(0).endsWith("/hello.txt.json"), "Unexpected URI: " + rows.get(0).getString(0));
        assertTrue(rows.get(1).getString(0).endsWith("/hello2.txt.gz.json"), "Unexpected URI: " + rows.get(1).getString(0));
    }

    @Test
    void everyFailedDocumentHasPathTraversalInUri(@TempDir Path tempDir) {
        CommitResultsTestConsumer.reset();

        try (LogCaptor logCaptor = LogCaptor.forName(Util.MAIN_LOGGER.getName())) {
            defaultWrite(newSparkSession().read().format(CONNECTOR_IDENTIFIER)
                .load("src/test/resources/mixed-files")
                .repartition(1)
                .write().format(CONNECTOR_IDENTIFIER)
                .option(Options.WRITE_COLLECTIONS, "partial-batch")
                .option(Options.WRITE_URI_SUFFIX, ".json")
                .option(Options.WRITE_ABORT_ON_FAILURE, false)
                // Gives each of the three documents that will fail a URI with a ".." segment.
                .option(Options.WRITE_URI_REPLACE, ".*/mixed-files/hello.json,'/hello.json',.*/mixed-files,'/a/..'")
                .option(Options.WRITE_ARCHIVE_PATH_FOR_FAILED_DOCUMENTS, tempDir.toFile().getAbsolutePath())
                .option(Options.WRITE_LISTENER_CLASS_NAME, "com.marklogic.spark.writer.CommitResultsTestConsumer")
                .option(Options.WRITE_LISTENER_MAX_FAILED_DOCUMENTS, 5)
            );

            assertCollectionSize("The JSON document should have been written.", "partial-batch", 1);
            assertEquals(3, CommitResultsTestConsumer.failureCount.get());
            assertEquals(0, tempDir.toFile().listFiles().length, "No archive file should exist, as none of the " +
                "failed documents could be added to one.");

            Stream.of("/a/../hello.txt.json", "/a/../hello.xml.json", "/a/../hello2.txt.gz.json").forEach(uri ->
                assertTrue(logCaptor.getWarnLogs().stream().anyMatch(log ->
                        log.startsWith("Not writing failed document with URI '" + uri + "' to the archive file")),
                    "Expected a warning for " + uri + "; warnings: " + logCaptor.getWarnLogs()));
            assertFalse(logCaptor.getInfoLogs().stream().anyMatch(log -> log.contains("Wrote failed documents to archive file")),
                "The user must not be pointed to an archive file that does not exist; logs: " + logCaptor.getInfoLogs());
        }
    }

    private void verifyArchiveRows(List<Row> rows) {
        assertEquals(3, rows.size(), "Expecting one row for each of the 3 failed documents.");

        Row row = rows.get(0);
        assertTrue(row.getString(0).endsWith("/hello.txt.json"), "Unexpected URI: " + row.getString(0));
        verifyMetadataColumns(row);

        row = rows.get(1);
        assertTrue(row.getString(0).endsWith("/hello.xml.json"), "Unexpected URI: " + row.getString(0));
        verifyMetadataColumns(row);

        row = rows.get(2);
        assertTrue(row.getString(0).endsWith("/hello2.txt.gz.json"), "Unexpected URI: " + row.getString(0));
        verifyMetadataColumns(row);
    }

    private void verifyMetadataColumns(Row row) {
        List<String> collections = CollectionConverters.asJava(row.getSeq(3));
        assertEquals(1, collections.size());
        assertEquals("partial-batch", collections.get(0));

        Map<String, Seq<?>> permissions = row.getJavaMap(4);
        assertTrue(permissions.get("spark-user-role").toString().contains("READ"));
        assertTrue(permissions.get("spark-user-role").toString().contains("UPDATE"));

        assertEquals(0, row.getInt(5));

        assertTrue(row.isNullAt(6));

        Map<String, Seq<?>> metadataValues = row.getJavaMap(7);
        assertEquals(0, metadataValues.size());
    }
}
