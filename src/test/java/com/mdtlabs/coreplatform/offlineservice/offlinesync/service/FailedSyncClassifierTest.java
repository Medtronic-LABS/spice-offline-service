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
    void inRequestTxnIdRepeatsAreDuplicate() {
        assertEquals(Category.DUPLICATE, FailedSyncClassifier.classify(
                "Duplicate txnId 319b4434 within request; already used by Household referenceId=65"));
        assertEquals(Category.DUPLICATE, FailedSyncClassifier.classify(
                "Household rejected: Duplicate txnId 319b4434 within request; already used by Household referenceId=65"));
    }

    @Test
    void duplicateWinsOverDeterministicAndTransient() {
        assertEquals(Category.DUPLICATE,
                FailedSyncClassifier.classify("Duplicate txnId HAPI-1094 Connection refused"));
    }

    @Test
    void anythingElseIsUnknown() {
        assertEquals(Category.UNKNOWN, FailedSyncClassifier.classify("something odd"));
    }

    /**
     * UHIS-3620 code review follow-up: a pattern genuinely near the start of the message (within
     * {@code CLASSIFICATION_WINDOW_CHARS}) still classifies normally - DETERMINISTIC still wins
     * over TRANSIENT, same as before the stored message could be this long.
     */
    @Test
    void patternWithinTheClassificationWindowStillClassifiesNormally() {
        assertEquals(Category.DETERMINISTIC,
                FailedSyncClassifier.classify("[503] during [POST] to [url]: {\"errorCode\": 404}"));
    }

    /**
     * UHIS-3620 code review follow-up (reviewer-reproduced case): a genuinely transient 503 whose
     * now-untruncated body happens to echo a nested 4xx errorCode well past the classification
     * window must stay TRANSIENT - that coincidental match must not silently make it DETERMINISTIC
     * and stop it being auto-retried.
     */
    @Test
    void transient503WithDeterministicLookingTextPastTheWindowStaysTransient() {
        String filler = "y".repeat(550);
        String message = "[503] during [POST] to [url]: " + filler + "{\"errorCode\": 404}";
        assertEquals(Category.TRANSIENT, FailedSyncClassifier.classify(message));
    }

    /**
     * UHIS-3620 code review follow-up (reviewer-reproduced case): a permanent 500 whose body
     * happens to echo a HAPI error id well past the classification window must stay UNKNOWN, not
     * DETERMINISTIC - the same body position that makes it too far away to classify as transient
     * also makes it too far away to classify as a genuine deterministic signal.
     */
    @Test
    void permanent500WithHapiIdPastTheWindowStaysUnknown() {
        String filler = "y".repeat(550);
        String message = "[500] during [POST] to [url]: " + filler + "HAPI-1094: validation failed";
        assertEquals(Category.UNKNOWN, FailedSyncClassifier.classify(message));
    }

    /**
     * UHIS-3620 code review follow-up (reviewer-reproduced case): a permanent 500 whose body
     * happens to mention "Connection reset" well past the classification window must stay UNKNOWN,
     * not TRANSIENT - that coincidental match must not silently make it auto-retried.
     */
    @Test
    void permanent500WithConnectionResetPastTheWindowStaysUnknown() {
        String filler = "y".repeat(550);
        String message = "[500] during [POST] to [url]: " + filler + "Connection reset by peer";
        assertEquals(Category.UNKNOWN, FailedSyncClassifier.classify(message));
    }
}
