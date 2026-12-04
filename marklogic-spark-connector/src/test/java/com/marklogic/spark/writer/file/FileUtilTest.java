/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.writer.file;

import com.marklogic.spark.ConnectorException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class FileUtilTest {

    @Test
    void makePathFromRegularURI() {
        assertEquals("/base/path/to/doc.xml", makePath("/path/to/doc.xml"));
    }

    @Test
    void noForwardSlash() {
        assertEquals("/base/path/to/doc.xml", makePath("path/to/doc.xml"));
    }

    @Test
    void justFilename() {
        assertEquals("/base/doc.xml", makePath("doc.xml"));
    }

    /**
     * This was altered in the 2.7.0 to fix a bug where a URI with two or more colons and
     * no leading slash causing a URISyntaxException when the Hadoop Path constructor was called. This
     * test was only testing the construction of the String path and not the Hadoop Path, which is how
     * the bugged was missed. Based on Copilot's advice of prepending "./" to an opaque URI to make the Hadoop Path
     * constructor happy, we no longer construct a java.net.URI and no longer call "getSchemeSpecificPart", which
     * was dropping the text occurring before the first colon.
     */
    @Test
    void opaqueURI() {
        assertEquals("/base/org:example:123.xml", makePath("org:example:123.xml"),
            "An opaque URI - i.e. with colons and no leading '/' should be prefixed with './' to make it a valid " +
                "Hadoop Path.");
    }

    @Test
    void uriWithSpace() {
        assertEquals("/base/has space.json", makePath("has space.json"));
    }

    @Test
    void allKindsOfStuff() {
        assertEquals("/base/has+lots of&/stuff_in-it.json", makePath("has+lots of&/stuff_in-it.json"));
    }

    @Test
    void fileBasedUri() {
        assertEquals("/base/hey.json", makePath("file://tmp/hey.json"), "Per the fixes for 1.4.0, " +
            "we're retaining the behavior where the scheme is removed for a non-opaque URI. This ensures we don't " +
            "try to files with e.g. 'http://' or 'file://' in the URI. This won't prevent issues like writing files " +
            "to Azure Storage, which doesn't allow colons - a colon can appear anywhere in the URI and still be valid.");
    }

    @Test
    void httpBasedUri() {
        assertEquals("/base/path/to/file.xml", makePath("https://www.exampple.org/path/to/file.xml"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "/../x.json",
        "../x.json",
        "a/../../x.json",
        "/a/b/../../../x.json",
        "..",
        "/%2e%2e/x.json",
        "file://host/../x.json",
        "https://example.org/a/../../x.json",
        "org:../../x.json",
        "/has space/../../x.json",
        "..\\x.json"
    })
    void pathTraversalIsRejected(String uri) {
        ConnectorException ex = assertThrows(ConnectorException.class, () -> makePath(uri));
        assertTrue(ex.getMessage().contains("contains a '..' path segment"), ex.getMessage());
    }

    @Test
    void errorIdentifiesOriginalEncodedUri() {
        ConnectorException ex = assertThrows(ConnectorException.class, () -> makePath("/a/%2e%2e/x.json"));
        assertTrue(ex.getMessage().startsWith("Unable to write document with URI '/a/%2e%2e/x.json';"),
            "The error should show the URI as stored in MarkLogic so the user can find the document; error: " + ex.getMessage());
    }

    @Test
    void dotsWithinSegmentAreAllowed() {
        assertEquals("/base/a..b/..c/d...json", makePath("/a..b/..c/d...json"));
        assertEquals("/base/a/b.json", makePath("/a/./b.json"));
    }

    /**
     * These URIs are accepted because "%2e%2e" is never decoded into ".." on the way to the file system: a URI that
     * cannot be parsed is used as-is, and Hadoop's Path treats a "%" as a literal character. If either of those ever
     * changes, these URIs would write outside the output path, and this test will fail.
     */
    @Test
    void percentEncodedDotsThatAreNotDecodedStayLiteral() {
        assertEquals("/base/has space/%2e%2e/x.json", makePath("/has space/%2e%2e/x.json"),
            "The space makes the URI unparseable, so it is used as-is.");
        assertEquals("/base/a/%2e%2e/x.json", makePath("/a/%252e%252e/x.json"),
            "A double-encoded URI is decoded once, resulting in a directory literally named '%2e%2e'.");
    }

    @Test
    void hasPathTraversal() {
        assertTrue(FileUtil.hasPathTraversal("/a/../b"));
        assertTrue(FileUtil.hasPathTraversal("a\\..\\b"));
        assertTrue(FileUtil.hasPathTraversal(".."));
        assertFalse(FileUtil.hasPathTraversal("/a..b/..c/d.."));
        assertFalse(FileUtil.hasPathTraversal("/a/%2e%2e/b"), "This only checks the value as given; it does not decode it.");
        assertFalse(FileUtil.hasPathTraversal(null));
    }

    private String makePath(String uri) {
        return FileUtil.makePathFromDocumentURI("/base", uri).toString();
    }
}
