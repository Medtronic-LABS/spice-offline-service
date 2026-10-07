package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.FailedSyncClassifier.Category;

class FailedSyncClassifierTest {

    @Test
    void blankAndNullAreBlank() {
        assertEquals(Category.BLANK, FailedSyncClassifier.classify(null));
        assertEquals(Category.BLANK, FailedSyncClassifier.classify("  "));
    }

    @Test
    void connectionProblemsAreTransient() {
        assertEquals(Category.TRANSIENT, FailedSyncClassifier.classify("java.net.ConnectException: Connection refused"));
        assertEquals(Category.TRANSIENT, FailedSyncClassifier.classify("Read timed out executing POST"));
        assertEquals(Category.TRANSIENT, FailedSyncClassifier.classify("[503] during [POST] to [x]"));
    }

    @Test
    void payloadErrorsAreDeterministic() {
        assertEquals(Category.DETERMINISTIC, FailedSyncClassifier.classify("HAPI-1094: Resource not found"));
        assertEquals(Category.DETERMINISTIC, FailedSyncClassifier.classify("Household Member not Found"));
        assertEquals(Category.DETERMINISTIC, FailedSyncClassifier.classify("{\"errorCode\": 404}"));
    }

    @Test
    void deterministicWinsOverTransient() {
        assertEquals(Category.DETERMINISTIC,
                FailedSyncClassifier.classify("Connection reset ... StackOverflowError"));
    }

    @Test
    void anythingElseIsUnknown() {
        assertEquals(Category.UNKNOWN, FailedSyncClassifier.classify("something odd"));
    }
}
