package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.io.InputStream;

/**
 * <p>
 * What {@code fetchSyncedData} hands back to its controller: either a freshly assembled payload
 * that still needs serializing, or already-gzipped bytes read straight out of a pre-generated file.
 * </p>
 * <p>
 * The distinction exists purely so a cache hit can be streamed through without being deserialized
 * and re-gzipped on the request thread - re-encoding a payload that has historically reached tens
 * of megabytes would give back a meaningful share of the latency this pre-generation exists to
 * remove. Both cases are wire-identical to the client: the endpoint already sends
 * {@code Content-Encoding: gzip} either way.
 * </p>
 *
 * <p>
 * {@code data} is deliberately typed as {@link Object}: most slices assemble an
 * {@link OfflineSyncResponseDTO}, but member-assessment-history assembles a bare
 * {@code List<AssessmentHistoryItemDTO>}. Both are handed to Jackson verbatim by the controller,
 * so the exact type does not matter here - only that a live payload still needs serializing.
 * </p>
 *
 * @param data          the assembled payload, when it still needs serializing; null on a cache hit
 * @param gzippedStream gzipped JSON to copy verbatim to the response; null on live assembly
 */
public record SyncResponsePayload(Object data, InputStream gzippedStream) {

    public static SyncResponsePayload ofData(Object data) {
        return new SyncResponsePayload(data, null);
    }

    public static SyncResponsePayload ofGzippedStream(InputStream gzippedStream) {
        return new SyncResponsePayload(null, gzippedStream);
    }

    public boolean isAlreadyGzipped() {
        return gzippedStream != null;
    }
}
