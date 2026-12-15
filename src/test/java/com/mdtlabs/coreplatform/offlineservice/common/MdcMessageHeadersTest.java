package com.mdtlabs.coreplatform.offlineservice.common;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.mdtlabs.coreplatform.commonservice.common.logger.MdcFilter;

/**
 * UHIS-3151: the log context (traceId, userId, tenantId) travels across the queue in its own headers and the
 * numeric {@link Constants#FIELD_TRACE_ID} header (the offline_sync row id) is left alone.
 */
class MdcMessageHeadersTest {

    @AfterEach
    void clearMdc() {
        MDC.clear();
    }

    @Test
    void copyToAddsAllThreeIdsAndLeavesTheNumericTraceIdAlone() {
        MDC.put(MdcFilter.TRACE_ID, "req-1");
        MDC.put(MdcFilter.USER_ID, "42");
        MDC.put(MdcFilter.TENANT_ID, "7");
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, 1234L);

        MdcMessageHeaders.copyTo(headers);

        assertEquals("req-1", headers.get(MdcFilter.HEADER_REQUEST_ID));
        assertEquals("42", headers.get(MdcFilter.HEADER_USER_ID));
        assertEquals("7", headers.get(MdcFilter.HEADER_TENANT_ID));
        assertEquals(1234L, headers.get(Constants.FIELD_TRACE_ID), "the offline_sync row id must stay a number");
        assertEquals(4, headers.size());
    }

    @Test
    void copyToWithoutContextAddsNothing() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, 5L);

        MdcMessageHeaders.copyTo(headers);

        assertEquals(Map.of(Constants.FIELD_TRACE_ID, 5L), headers);
    }

    @Test
    void copyToSkipsOnlyTheIdsThatAreMissing() {
        MDC.put(MdcFilter.TRACE_ID, "req-2");
        Map<String, Object> headers = new HashMap<>();

        MdcMessageHeaders.copyTo(headers);

        assertEquals(Map.of(MdcFilter.HEADER_REQUEST_ID, "req-2"), headers);
    }

    @Test
    void restoreFromPutsTheCarriedIdsInTheMdcAndCloseClearsThem() {
        Map<String, Object> headers = Map.of(MdcFilter.HEADER_REQUEST_ID, "req-3",
                MdcFilter.HEADER_USER_ID, "42", MdcFilter.HEADER_TENANT_ID, "7");

        try (var _ = MdcMessageHeaders.restoreFrom(headers)) {
            assertEquals("req-3", MDC.get(MdcFilter.TRACE_ID));
            assertEquals("42", MDC.get(MdcFilter.USER_ID));
            assertEquals("7", MDC.get(MdcFilter.TENANT_ID));
        }

        assertNull(MDC.get(MdcFilter.TRACE_ID));
        assertNull(MDC.get(MdcFilter.USER_ID));
        assertNull(MDC.get(MdcFilter.TENANT_ID));
        assertTrue(MDC.getCopyOfContextMap() == null || MDC.getCopyOfContextMap().isEmpty());
    }

    @Test
    void closePutsBackTheContextTheThreadHadBefore() {
        MDC.put(MdcFilter.TRACE_ID, "before");
        MDC.put(MdcFilter.USER_ID, "1");

        try (var _ = MdcMessageHeaders.restoreFrom(
                Map.of(MdcFilter.HEADER_REQUEST_ID, "inside"))) {
            assertEquals("inside", MDC.get(MdcFilter.TRACE_ID));
            assertNull(MDC.get(MdcFilter.USER_ID), "the old user must not leak into this message");
        }

        assertEquals("before", MDC.get(MdcFilter.TRACE_ID));
        assertEquals("1", MDC.get(MdcFilter.USER_ID));
    }

    @Test
    void missingRequestIdGetsAGeneratedTraceIdAndTheOptionalIdsStayAbsent() {
        try (var _ = MdcMessageHeaders.restoreFrom(new HashMap<String, Object>())) {
            assertDoesNotThrow(() -> UUID.fromString(MDC.get(MdcFilter.TRACE_ID)));
            assertNull(MDC.get(MdcFilter.USER_ID));
            assertNull(MDC.get(MdcFilter.TENANT_ID));
        }
    }

    @Test
    void nullHeadersStillGetAGeneratedTraceId() {
        try (var _ = MdcMessageHeaders.restoreFrom(null)) {
            assertDoesNotThrow(() -> UUID.fromString(MDC.get(MdcFilter.TRACE_ID)));
        }
        assertNull(MDC.get(MdcFilter.TRACE_ID));
    }

    @Test
    void theNumericRowIdIsNeverUsedAsTheTraceId() {
        Map<String, Object> headers = new HashMap<>();
        headers.put(Constants.FIELD_TRACE_ID, 99L);

        try (var _ = MdcMessageHeaders.restoreFrom(headers)) {
            assertNotEquals("99", MDC.get(MdcFilter.TRACE_ID));
            assertDoesNotThrow(() -> UUID.fromString(MDC.get(MdcFilter.TRACE_ID)));
        }
        assertEquals(99L, headers.get(Constants.FIELD_TRACE_ID));
    }

    @Test
    void unsafeHeaderValuesAreRejectedSoTheyCannotForgeALogLine() {
        Map<String, Object> headers = Map.of(
                MdcFilter.HEADER_REQUEST_ID, "bad id\n{\"forged\":true}",
                MdcFilter.HEADER_USER_ID, "x".repeat(65),
                MdcFilter.HEADER_TENANT_ID, "");

        try (var _ = MdcMessageHeaders.restoreFrom(headers)) {
            assertDoesNotThrow(() -> UUID.fromString(MDC.get(MdcFilter.TRACE_ID)));
            assertNull(MDC.get(MdcFilter.USER_ID));
            assertNull(MDC.get(MdcFilter.TENANT_ID));
        }
    }

    @Test
    void aNumericHeaderValueIsAcceptedAsTheUserId() {
        try (var _ = MdcMessageHeaders.restoreFrom(
                Map.of(MdcFilter.HEADER_USER_ID, 42, MdcFilter.HEADER_TENANT_ID, 7L))) {
            assertEquals("42", MDC.get(MdcFilter.USER_ID));
            assertEquals("7", MDC.get(MdcFilter.TENANT_ID));
        }
    }

    @Test
    void successiveMessagesDoNotSeeEachOthersContext() {
        try (var _ = MdcMessageHeaders.restoreFrom(Map.of(
                MdcFilter.HEADER_REQUEST_ID, "req-a", MdcFilter.HEADER_USER_ID, "1", MdcFilter.HEADER_TENANT_ID, "9"))) {
            assertEquals("req-a", MDC.get(MdcFilter.TRACE_ID));
        }
        try (var _ = MdcMessageHeaders.restoreFrom(Map.of(MdcFilter.HEADER_REQUEST_ID, "req-b"))) {
            assertEquals("req-b", MDC.get(MdcFilter.TRACE_ID));
            assertNull(MDC.get(MdcFilter.USER_ID));
            assertNull(MDC.get(MdcFilter.TENANT_ID));
        }
        assertNull(MDC.get(MdcFilter.TRACE_ID));
    }

    @Test
    void scopeIsRestoredEvenWhenTheWorkInsideThrows() {
        MDC.put(MdcFilter.TRACE_ID, "outer");
        try {
            try (var _ = MdcMessageHeaders.restoreFrom(
                    Map.of(MdcFilter.HEADER_REQUEST_ID, "inner"))) {
                throw new IllegalStateException("boom");
            }
        } catch (IllegalStateException expected) {
            assertEquals("boom", expected.getMessage());
        }
        assertEquals("outer", MDC.get(MdcFilter.TRACE_ID));
    }
}
