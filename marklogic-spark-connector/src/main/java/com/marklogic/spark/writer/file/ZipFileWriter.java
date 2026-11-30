/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.writer.file;

import com.marklogic.spark.ConnectorException;
import com.marklogic.spark.ContextSupport;
import com.marklogic.spark.Options;
import com.marklogic.spark.Util;
import com.marklogic.spark.api.FileWriteListener;
import com.marklogic.spark.reader.document.DocumentRowSchema;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.util.SerializableConfiguration;

import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

public class ZipFileWriter implements DataWriter<InternalRow> {

    // Default threshold for logging a warning about large zip files. Based on some math with Copilot about heap usage:
    // 46 bytes per zip entry; 100 bytes on average for URI length; 500k entries = ~70MB of heap usage.
    // With a default of 10 Spark tasks per executor, that would be ~700MB of heap usage if all tasks hit the threshold.
    // That is a reasonable time to log a warning about potential heap space usage.
    private static final int DEFAULT_WARN_THRESHOLD = 500000;

    // XQuery to determine document format via indexes without loading document content.
    // Works on all MarkLogic versions, while the simpler cts:document-format-query requires MarkLogic 11 or later.
    // This is only used when streaming, when the small cost of doing these queries is likely to be negligible compared
    // to the overhead of retrieving each document one at a time.
    private static final String GET_DOCUMENT_FORMAT_QUERY = """
        declare variable $URI external;
        if (xdmp:exists(cts:search(/, cts:and-query((
          cts:document-query($URI),
          cts:term-query(xdmp:hash64('jsonFormat()'))
        ))))) then "JSON"
        else if (xdmp:exists(cts:search(/, cts:and-query((
          cts:document-query($URI),
          cts:term-query(xdmp:hash64('xmlFormat()'))
        ))))) then "XML"
        else if (xdmp:exists(cts:search(/, cts:and-query((
          cts:document-query($URI),
          cts:term-query(xdmp:hash64('binaryFormat()'))
        ))))) then "BINARY"
        else if (xdmp:exists(cts:search(/, cts:and-query((
          cts:document-query($URI),
          cts:term-query(xdmp:hash64('textFormat()'))
        ))))) then "TEXT"
        else ""
        """;

    private final ContextSupport context;
    private final SerializableConfiguration hadoopConfiguration;

    private final String path;
    private final Path zipPath;
    private final int warnThreshold;

    // These can be instantiated lazily depending on which constructor is used.
    private ContentWriter contentWriter;
    private ZipOutputStream zipOutputStream;

    private int zipEntryCounter;
    private boolean hasLoggedThresholdWarning;

    // Support for notifying a FileWriteListener as URIs are processed. Distinct from zipEntryCounter above, which
    // increments once per zip entry (content and, when present, metadata are each their own entry) -- a caller
    // reporting on "documents processed" wants one count per URI regardless of whether it produced one or two
    // zip entries.
    private final FileWriteListener fileWriteListener;
    private final int fileWriteListenerProgressInterval;
    private long uriCounter;
    private long nextFileWriteListenerThreshold;

    ZipFileWriter(Map<String, String> properties, SerializableConfiguration hadoopConfiguration, int partitionId) {
        this(properties.get("path"), properties, hadoopConfiguration, partitionId, true);
    }

    public ZipFileWriter(String path, Map<String, String> properties, SerializableConfiguration hadoopConfiguration,
                         int partitionId, boolean createZipFileImmediately) {
        this.path = path;
        this.zipPath = makeFilePath(path, partitionId);
        this.context = new ContextSupport(properties);
        this.hadoopConfiguration = hadoopConfiguration;
        this.warnThreshold = context.getIntOption(Options.WRITE_FILES_ZIP_WARN_THRESHOLD, DEFAULT_WARN_THRESHOLD, 0);
        this.fileWriteListener = makeFileWriteListener(properties);
        this.fileWriteListenerProgressInterval = context.getIntOption(Options.WRITE_FILES_LISTENER_PROGRESS_INTERVAL, 0, 0);
        this.nextFileWriteListenerThreshold = fileWriteListenerProgressInterval;

        if (createZipFileImmediately) {
            createZipFileAndContentWriter();
        }
    }

    private static FileWriteListener makeFileWriteListener(Map<String, String> properties) {
        final String className = properties.get(Options.WRITE_FILES_LISTENER_CLASS_NAME);
        if (className == null || className.isEmpty()) {
            return null;
        }

        Map<String, String> params = new HashMap<>();
        properties.forEach((key, value) -> {
            if (key.startsWith(Options.WRITE_FILES_LISTENER_PARAM_PREFIX)) {
                params.put(key.substring(Options.WRITE_FILES_LISTENER_PARAM_PREFIX.length()), value);
            }
        });

        Object listenerInstance;
        try {
            Class<?> clazz = Class.forName(className);
            listenerInstance = clazz.getDeclaredConstructor(Map.class).newInstance(params);
        } catch (Exception e) {
            throw new ConnectorException(String.format("Failed to instantiate FileWriteListener class: %s", className), e);
        }

        if (listenerInstance instanceof FileWriteListener fileWriteListener) {
            return fileWriteListener;
        }
        throw new ConnectorException(String.format("Class %s does not implement FileWriteListener", className));
    }


    @Override
    public void write(InternalRow row) throws IOException {
        if (contentWriter == null) {
            createZipFileAndContentWriter();
        }
        Objects.requireNonNull(zipOutputStream);
        Objects.requireNonNull(contentWriter);

        final String uri = row.getString(0);
        // As of 2.7.0, not doing any special handling for an "opaque" URI which appears to be fine as a zip entry name.
        final String entryName = uri;
        FileUtil.verifyNoPathTraversal(entryName);

        String format = DocumentRowSchema.getFormat(row);

        if (contentWriter.isStreamingFiles()) {
            // Determine document format via indexes to avoid loading the entire document into memory via DocumentPage.
            // This is a workaround for server bug MLE-27191 where the format header is incorrect in multipart responses
            // for binary documents that contain JSON/XML content.
            String detectedFormat = getDocumentFormatViaIndexes(uri);
            if (!detectedFormat.isEmpty()) {
                format = detectedFormat;
            }

            writeMetadataEntryIfNecessary(row, uri, entryName, format);
            zipOutputStream.putNextEntry(new ZipEntry(entryName));
            this.contentWriter.writeContent(row, zipOutputStream);
            zipEntryCounter++;
        } else {
            writeMetadataEntryIfNecessary(row, uri, entryName, format);
            zipOutputStream.putNextEntry(new ZipEntry(entryName));
            this.contentWriter.writeContent(row, zipOutputStream);
            zipEntryCounter++;
        }
        logThresholdWarningIfNecessary();
        uriCounter++;
        notifyFileWriteListenerIfNecessary();
    }

    /**
     * Closes the zip file before reporting success, so that a failure to finish writing it - e.g. writing the central
     * directory or completing an object store upload - fails the Spark task instead of being silently ignored.
     */
    @Override
    public WriterCommitMessage commit() {
        closeZipOutputStream();
        if (fileWriteListener != null) {
            // Always report the true final count, even if it didn't land exactly on a progress-interval boundary.
            fileWriteListener.onUrisProcessed(uriCounter);
        }
        return new ZipCommitMessage(path, zipPath.toString(), zipEntryCounter);
    }

    @Override
    public void abort() {
        // No action to take.
    }

    @Override
    public void close() {
        try {
            closeZipOutputStream();
        } finally {
            IOUtils.closeQuietly(contentWriter);
        }
    }

    // Closes at most once, so close() after commit() - or after a failed commit() - does not retry finishing the zip.
    private void closeZipOutputStream() {
        if (zipOutputStream != null) {
            ZipOutputStream stream = zipOutputStream;
            zipOutputStream = null;
            try {
                stream.close();
            } catch (IOException e) {
                throw new ConnectorException(String.format("Unable to finish writing zip file %s; cause: %s",
                    zipPath, e.getMessage()), e);
            }
        }
    }

    private void createZipFileAndContentWriter() {
        if (Util.MAIN_LOGGER.isDebugEnabled()) {
            Util.MAIN_LOGGER.debug("Will write file at: {}", zipPath);
        }
        this.contentWriter = new ContentWriter(context.getProperties());
        try {
            FileSystem fileSystem = zipPath.getFileSystem(hadoopConfiguration.value());
            fileSystem.setWriteChecksum(false);
            zipOutputStream = new ZipOutputStream(fileSystem.create(zipPath, true));
        } catch (IOException e) {
            throw new ConnectorException("Unable to create stream for writing zip file: " + e.getMessage(), e);
        }
    }

    private void writeMetadataEntryIfNecessary(InternalRow row, String uri, String entryName, String format) throws IOException {
        // Always encode format for consistency, whether streaming or not.
        // For streaming, format is detected via indexes. For non-streaming, format comes from the row.
        if (this.context.isStreamingFiles() && context.hasOption(Options.READ_DOCUMENTS_CATEGORIES)) {
            final String metadataEntryName = buildMetadataEntryName(entryName, format);
            zipOutputStream.putNextEntry(new ZipEntry(metadataEntryName));
            this.contentWriter.writeMetadataWhileStreaming(uri, zipOutputStream);
            zipEntryCounter++;
        } else if (hasMetadata(row)) {
            final String metadataEntryName = buildMetadataEntryName(entryName, format);
            zipOutputStream.putNextEntry(new ZipEntry(metadataEntryName));
            this.contentWriter.writeMetadata(row, zipOutputStream);
            zipEntryCounter++;
        }
    }

    /**
     * Builds a metadata entry name encoding the document format.
     * This allows import logic to detect the format during import.
     *
     * @param entryName the document URI/entry name
     * @param format    the document format, which can be null
     * @return the metadata entry name (e.g., "/doc.xml.BINARY.metadata")
     */
    private String buildMetadataEntryName(String entryName, String format) {
        String metadataEntryName = new MetadataEntryName(entryName, format).makeMetadataEntryName();
        // The entry name has already been validated, so a ".." segment here is introduced by the format, which comes
        // from the row and is not otherwise validated.
        if (FileUtil.hasPathTraversal(metadataEntryName)) {
            throw new ConnectorException(String.format(
                "Unable to write metadata for document with URI '%s'; its format '%s' results in the zip entry name " +
                    "'%s', which contains a '..' path segment; that is not allowed as it could cause data to be " +
                    "written outside of the directory that the zip file is extracted to.",
                entryName, format, metadataEntryName));
        }
        return metadataEntryName;
    }

    private boolean hasMetadata(InternalRow row) {
        return !row.isNullAt(3) || !row.isNullAt(4) || !row.isNullAt(5) || !row.isNullAt(6) || !row.isNullAt(7);
    }

    /**
     * Copies some of what MLCP's ArchiveWriter does, but does not create a zip file per document type. The reason
     * for that behavior in MLCP isn't known. It would not help for importing the zip files, where the URI extension will
     * determine the document type. And it seems like unnecessary zip file generation - i.e. if a user wants to export
     * 10k XML and JSON docs in the same collection, getting 2 zip files instead of 1 seems like surprising behavior.
     * Additionally, a user can arrive at that outcome if desired by using Spark to repartion the dataset based on
     * the "format" column.
     *
     * @param path
     * @param partitionId
     * @return
     */
    private Path makeFilePath(String path, int partitionId) {
        final String timestamp = new SimpleDateFormat("yyyyMMddHHmmssZ").format(new Date());
        final String zipFilename = String.format("%s-%d.zip", timestamp, partitionId);
        // Fixed a bug in 1.x (fixed in 2.0) by using a Path here instead of string concatenation with File.separator.
        // Using File.separator on Windows would result in a "\" in an S3 URL, which is awkward for a user to work with,
        // and appears buggy and unexpected.
        return new Path(path, zipFilename);
    }

    /**
     * Determines the document format at the given URI via indexes without loading document content.
     * Returns "JSON", "XML", "BINARY", "TEXT", or empty string if format cannot be determined.
     */
    private String getDocumentFormatViaIndexes(String uri) {
        try {
            String format = contentWriter.getDatabaseClient()
                .newServerEval()
                .xquery(GET_DOCUMENT_FORMAT_QUERY)
                .addVariable("URI", uri)
                .evalAs(String.class);

            return format != null ? format : "";
        } catch (Exception e) {
            // Document doesn't exist, permissions issue, etc. - return empty string
            Util.MAIN_LOGGER.debug("Unexpected error when trying to determine document format for {}; cause: {}",
                uri, e.getMessage());
            return "";
        }
    }

    private void logThresholdWarningIfNecessary() {
        if (warnThreshold > 0 && !hasLoggedThresholdWarning && zipEntryCounter >= warnThreshold) {
            Util.MAIN_LOGGER.warn(
                "Zip file {} has {} entries. Large zip files keep entry metadata in memory, which may cause JVM heap pressure. " +
                    "To reduce entries per file, increase the number of partitions per forest for reading data from MarkLogic.",
                zipPath.getName(), zipEntryCounter
            );
            hasLoggedThresholdWarning = true;
        }
    }

    private void notifyFileWriteListenerIfNecessary() {
        if (fileWriteListener == null || fileWriteListenerProgressInterval <= 0) {
            return;
        }
        if (uriCounter >= nextFileWriteListenerThreshold) {
            fileWriteListener.onUrisProcessed(uriCounter);
            nextFileWriteListenerThreshold += fileWriteListenerProgressInterval;
        }
    }

    public String getZipFilePath() {
        return zipPath.toString();
    }
}
