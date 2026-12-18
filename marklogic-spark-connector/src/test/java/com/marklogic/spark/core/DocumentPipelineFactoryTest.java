/*
 * Copyright (c) 2023-2026 Progress Software Corporation and/or its subsidiaries or affiliates. All Rights Reserved.
 */
package com.marklogic.spark.core;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.marklogic.spark.Context;
import com.marklogic.spark.Options;

class DocumentPipelineFactoryTest {

    @Test
    void noOptionsReturnsNull() {
        Map<String, String> options = new HashMap<>();
        Context context = new Context(options);

        DocumentPipeline pipeline = DocumentPipelineFactory.newDocumentPipeline(context);

        assertNull(pipeline, "Pipeline should be null when no processing options are provided");
    }

    @Test
    void textExtractorOnly() {
        Map<String, String> options = new HashMap<>();
        options.put(Options.WRITE_EXTRACTED_TEXT, "true");
        Context context = new Context(options);

        DocumentPipeline pipeline = DocumentPipelineFactory.newDocumentPipeline(context);

        assertNotNull(pipeline, "Pipeline should be created with text extractor");
        assertNotNull(pipeline.getTextExtractor(), "TextExtractor should be present");
        assertNull(pipeline.getTextSplitter(), "TextSplitter should not be present");
        assertNull(pipeline.getEmbeddingProducer(), "EmbeddingProducer should not be present");
    }
}
