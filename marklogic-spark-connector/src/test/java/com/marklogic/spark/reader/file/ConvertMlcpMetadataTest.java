/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.reader.file;

import com.marklogic.client.io.DocumentMetadataHandle;
import com.marklogic.client.io.Format;
import com.marklogic.junit5.PermissionsTester;
import com.marklogic.spark.ConnectorException;
import com.marklogic.spark.dom.DOMHelper;
import com.sun.net.httpserver.HttpServer;
import org.jdom2.JDOMException;
import org.jdom2.input.SAXBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.ClassPathResource;

import javax.xml.namespace.QName;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ConvertMlcpMetadataTest {

    private static final String SECRET = "TOP-SECRET-CONTENT";

    @Test
    void unsupportedParserFeatureFailsBeforeReadingMetadata() {
        SAXBuilder builder = DOMHelper.newSecureSAXBuilder();
        String unsupportedFeature = "urn:test:unsupported-sax-feature";
        builder.setFeature(unsupportedFeature, true);

        ConnectorException ex = assertThrows(ConnectorException.class, () -> new MlcpMetadataConverter(builder));
        assertInstanceOf(JDOMException.class, ex.getCause());
        assertTrue(ex.getCause().getMessage().contains(unsupportedFeature));
    }

    @Test
    void test() throws Exception {
        InputStream input = new ClassPathResource("mlcp-metadata/complete.xml").getInputStream();
        MlcpMetadata mlcpMetadata = new MlcpMetadataConverter().convert(input);
        assertEquals(Format.XML, mlcpMetadata.getFormat());

        DocumentMetadataHandle metadata = mlcpMetadata.getMetadata();

        assertEquals(2, metadata.getCollections().size());
        assertTrue(metadata.getCollections().contains("collection1"));
        assertTrue(metadata.getCollections().contains("collection2"));

        assertEquals(10, metadata.getQuality());

        assertEquals(2, metadata.getMetadataValues().size());
        assertEquals("value1", metadata.getMetadataValues().get("meta1"));
        assertEquals("value2", metadata.getMetadataValues().get("meta2"));

        assertEquals(2, metadata.getProperties().size());
        assertEquals("value1", metadata.getProperties().get(new QName("org:example", "key1")));
        assertEquals("value2", metadata.getProperties().get("key2"));

        assertEquals(2, metadata.getPermissions().size());
        PermissionsTester tester = new PermissionsTester(metadata.getPermissions());
        tester.assertReadPermissionExists("spark-user-role");
        tester.assertUpdatePermissionExists("spark-user-role");
        tester.assertReadPermissionExists("qconsole-user");
    }

    @Test
    void externalEntityIsRejected(@TempDir Path tempDir) throws IOException {
        Path secretFile = Files.writeString(tempDir.resolve("secret.txt"), SECRET);
        String xml = "<!DOCTYPE x [<!ENTITY xxe SYSTEM \"" + secretFile.toUri() + "\">]>" +
            metadata("<collectionsList><string>&xxe;</string></collectionsList>");

        assertDoctypeIsRejected(xml);
    }

    @Test
    void externalEntityInPermStringIsRejected(@TempDir Path tempDir) throws IOException {
        Path secretFile = Files.writeString(tempDir.resolve("secret.txt"), SECRET);
        String permString = "<!DOCTYPE x [<!ENTITY xxe SYSTEM \"" + secretFile.toUri() + "\">]>" +
            "<sec:permissions xmlns:sec='http://marklogic.com/xdmp/security'><sec:permission>" +
            "<sec:capability>&xxe;</sec:capability><sec:role-id>1</sec:role-id>" +
            "</sec:permission></sec:permissions>";

        // The permString text is parsed as a second XML document, so its DOCTYPE is escaped within the metadata entry.
        String xml = metadata("<permissionsList><com.marklogic.xcc.ContentPermission><role>some-role</role>" +
            "<roleId>1</roleId></com.marklogic.xcc.ContentPermission></permissionsList>" +
            "<permString>" + permString.replace("&", "&amp;").replace("<", "&lt;") + "</permString>");

        assertDoctypeIsRejected(xml);
    }

    @Test
    void externalDtdIsNotRequested() throws IOException {
        AtomicInteger requestCount = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestCount.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            String dtdUrl = "http://127.0.0.1:" + server.getAddress().getPort() + "/evil.dtd";
            assertDoctypeIsRejected("<!DOCTYPE x [<!ENTITY % remote SYSTEM \"" + dtdUrl + "\"> %remote;]>" + metadata(""));
            assertEquals(0, requestCount.get(), "The parser must not make any network requests for an external DTD.");
        } finally {
            server.stop(0);
        }
    }

    private static String metadata(String children) {
        return "<com.marklogic.contentpump.DocumentMetadata>" + children + "</com.marklogic.contentpump.DocumentMetadata>";
    }

    private static void assertDoctypeIsRejected(String xml) {
        InputStream input = new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8));
        JDOMException ex = assertThrows(JDOMException.class, () -> new MlcpMetadataConverter().convert(input));
        assertTrue(ex.getMessage().contains("disallow-doctype-decl"), "Unexpected error: " + ex.getMessage());
        assertFalse(ex.getMessage().contains(SECRET), "The error must not contain the file content: " + ex.getMessage());
    }
}
