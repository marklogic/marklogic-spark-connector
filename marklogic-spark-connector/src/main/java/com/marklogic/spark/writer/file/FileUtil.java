/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.writer.file;

import com.marklogic.spark.ConnectorException;
import com.marklogic.spark.Util;
import org.apache.hadoop.fs.Path;

import java.net.URI;
import java.net.URISyntaxException;

public interface FileUtil {

    static Path makePathFromDocumentURI(String basePath, String documentURI) {
        verifyNoPathTraversalInDocumentURI(documentURI);
        documentURI = toFilePath(documentURI);

        if (documentURI.charAt(0) == '/') {
            return new Path(basePath + documentURI);
        }
        // Updated in 2.7.0 based a bug involving multiple colons and no leading slash. Copilot noted that we can just
        // prepend the URI with "./" which will make the Hadoop Path constructor happy. That also means we no longer
        // chop off the text before the first colon, which was happening in the previous version. While this is a
        // change in behavior, it's a change for the better as it could also be considered that the behavior of
        // chopping off text as a bug (though it was copy/pasted from the MLCP codebase).
        return new Path(basePath, "./" + documentURI);
    }

    /**
     * Rejects a document URI that would result in a file path containing a ".." segment. Exposed so that a writer that
     * alters the URI before calling {@code makePathFromDocumentURI} - e.g. by adding a file extension - can validate
     * the URI as it exists in MarkLogic.
     */
    static void verifyNoPathTraversalInDocumentURI(String documentURI) {
        // Check the raw URI so that a traversal hidden behind a scheme or an opaque URI is also rejected.
        verifyNoPathTraversal(documentURI, documentURI);
        // The parsed path has percent-encoded characters decoded, so "%2e%2e" becomes "..".
        verifyNoPathTraversal(toFilePath(documentURI), documentURI);
    }

    private static String toFilePath(String documentURI) {
        // Mostly copied from MLCP.
        try {
            URI uri = new URI(documentURI);
            // As of 1.4.0, an opaque URI will not cause a problem due to the inclusion of "./" in makePathFromDocumentURI.
            // We still parse the URI to get the path in case there is a scheme (e.g. file://).
            if (!uri.isOpaque()) {
                return uri.getPath();
            }
        } catch (URISyntaxException e) {
            // MLCP logs errors from parsing the URI at the "WARN" level. That seems noisy, as large numbers of URIs
            // could e.g. have spaces in them. So DEBUG is used instead.
            if (Util.MAIN_LOGGER.isDebugEnabled()) {
                Util.MAIN_LOGGER.debug("Unable to parse document URI: {}; will use unparsed URI as file path.", documentURI);
            }
        }
        return documentURI;
    }

    /**
     * Rejects a document URI or zip entry name containing a ".." segment, as it could otherwise result in a file being
     * written outside the user-specified directory, or a zip entry that escapes the directory it is extracted to.
     * Both "/" and "\" are treated as separators since the latter is a separator on Windows.
     */
    static void verifyNoPathTraversal(String documentURI) {
        verifyNoPathTraversal(documentURI, documentURI);
    }

    /**
     * @param pathToCheck the value to inspect for ".." segments, which may be a decoded form of the URI
     * @param uriForError the URI to include in the error message, which should be the URI as the user knows it
     */
    private static void verifyNoPathTraversal(String pathToCheck, String uriForError) {
        if (hasPathTraversal(pathToCheck)) {
            throw new ConnectorException(String.format(
                "Unable to write document with URI '%s'; the URI contains a '..' path segment, which is not " +
                    "allowed as it could cause data to be written outside of the specified output path.", uriForError));
        }
    }

    /**
     * For a caller that needs to decide for itself how to handle a value that {@code verifyNoPathTraversal} would
     * reject, such as skipping a document instead of failing.
     *
     * @return true if the given value has a ".." segment, with both "/" and "\" treated as separators
     */
    static boolean hasPathTraversal(String value) {
        if (value != null) {
            for (String segment : value.split("[/\\\\]")) {
                if ("..".equals(segment)) {
                    return true;
                }
            }
        }
        return false;
    }
}
