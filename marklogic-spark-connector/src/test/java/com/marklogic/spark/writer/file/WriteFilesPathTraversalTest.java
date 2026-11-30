/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.writer.file;

import com.marklogic.spark.Options;
import com.marklogic.spark.reader.document.DocumentRowSchema;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that a document URI cannot cause a file to be written outside the output directory. Does not require
 * MarkLogic.
 */
class WriteFilesPathTraversalTest {

    private SparkSession session;

    @AfterEach
    void afterEach() {
        if (session != null) {
            session.stop();
        }
    }

    @ParameterizedTest
    @CsvSource(value = {
        "/../../victim.txt,NONE",
        "/../../victim.txt,gzip",
        "/../../victim.txt,zip",
        "/a/..,NONE",
        "/a/..,gzip",
        "/a/..,zip"
    })
    void uriWithTraversalFailsJob(String uri, String compression, @TempDir Path root) throws Exception {
        Path exportDir = Files.createDirectories(root.resolve("exports/out"));
        Path victim = root.resolve("victim.txt");
        Files.writeString(victim, "ORIGINAL");

        Row row = RowFactory.create(uri, "PWNED".getBytes(StandardCharsets.UTF_8), "TEXT", null, null, null, null, null);
        Exception ex = assertThrows(Exception.class, () -> newWriter(row, compression).save(exportDir.toString()));

        String stackTrace = ExceptionUtils.getStackTrace(ex);
        assertTrue(stackTrace.contains("Unable to write document with URI '" + uri + "';"),
            "The error should identify the URI as it exists in MarkLogic, without any added extension; " + stackTrace);
        assertEquals("ORIGINAL", Files.readString(victim));
        assertFalse(Files.exists(root.resolve("victim.txt.gz")));
    }

    @Test
    void zipMetadataEntryWithTraversalInFormatFailsJob(@TempDir Path root) {
        Row row = RowFactory.create("safe.txt", "hello".getBytes(StandardCharsets.UTF_8), "/../../escape", null, null,
            10, null, null);

        Exception ex = assertThrows(Exception.class, () -> newWriter(row, "zip").save(root.toString()));
        String stackTrace = ExceptionUtils.getStackTrace(ex);
        assertTrue(stackTrace.contains("Unable to write metadata for document with URI 'safe.txt'; its format " +
                "'/../../escape' results in the zip entry name 'safe.txt./../../escape.metadata'"),
            "The error should identify the document by its real URI and name the format that caused the problem; " + stackTrace);
    }

    private DataFrameWriter<Row> newWriter(Row row, String compression) {
        session = SparkSession.builder().master("local[1]").config("spark.ui.enabled", "false").getOrCreate();
        DataFrameWriter<Row> writer = session.createDataFrame(List.of(row), DocumentRowSchema.SCHEMA)
            .write().format("marklogic").mode(SaveMode.Append);
        return "NONE".equals(compression) ? writer : writer.option(Options.WRITE_FILES_COMPRESSION, compression);
    }
}
