/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.core;

import com.marklogic.spark.ConnectorException;
import com.marklogic.spark.Context;
import com.marklogic.spark.Options;
import com.marklogic.spark.core.classifier.TextClassifierFactory;
import com.marklogic.spark.core.nuclia.DefaultNuaClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ExternalServiceValidatorTest {

    @ParameterizedTest
    @ValueSource(strings = {
        "https://169.254.169.254/",
        "https://127.0.0.1/",
        "https://localhost/api/v1",
        "https://[::1]/",
        "https://[fd00:ec2::254]/",
        "http://example.org/api/v1",
        "ftp://example.org/",
        "example.org",
        "https:///no-host"
    })
    void invalidNucliaUrl(String url) {
        DefaultNuaClient.Builder builder = DefaultNuaClient.builder("key");
        ConnectorException ex = assertThrows(ConnectorException.class, () -> builder.withApiUrl(url));
        assertTrue(ex.getMessage().contains(Options.WRITE_NUCLIA_API_URL), "Unexpected message: " + ex.getMessage());
    }

    @Test
    void validNucliaUrl() {
        assertDoesNotThrow(() -> DefaultNuaClient.builder("key").withApiUrl("https://8.8.8.8/api/v1"));
        assertDoesNotThrow(() -> DefaultNuaClient.builder("key").withApiUrl("https://aws-us-east-2-1.rag.progress.cloud/api/v1"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"localhost", "127.0.0.1", "169.254.169.254", "[::1]", "0.0.0.0"})
    void invalidClassifierHost(String host) {
        ConnectorException ex = assertThrows(ConnectorException.class, () ->
            ExternalServiceValidator.validateHost(Options.WRITE_CLASSIFIER_HOST, host));
        assertTrue(ex.getMessage().contains(Options.WRITE_CLASSIFIER_HOST), "Unexpected message: " + ex.getMessage());
    }

    @Test
    void validClassifierHost() {
        assertDoesNotThrow(() -> ExternalServiceValidator.validateHost(Options.WRITE_CLASSIFIER_HOST, "8.8.8.8"));
    }

    @Test
    void classifierConfigRejectsInternalHost() {
        for (String host : new String[]{"localhost", "169.254.169.254"}) {
            Context context = new Context(Map.of(Options.WRITE_CLASSIFIER_HOST, host));
            assertThrows(ConnectorException.class, () -> TextClassifierFactory.newTextClassifier(context));
        }
    }
}
