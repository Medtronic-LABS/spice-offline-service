package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.Arrays;

/**
 * The slices a first-time sync is fetched as. The mobile app calls one endpoint per slice
 * (concurrently for the mergeable file slices, then member-assessment-history), so each included
 * slice is pre-generated, stored and served independently.
 * <p>
 * Mergeable slices carry their own {@code lastSyncTime} and are refreshed incrementally: a nightly
 * delta is merged onto the stored snapshot. member-assessment-history is different - the upstream
 * endpoint ignores {@code lastSyncTime} and always returns the full history for the scope, so it
 * has no delta to merge and is instead rebuilt in full each refresh ({@link #supportsIncrementalMerge()}
 * is false).
 * <p>
 * {@link #PREGNANCY_INFO} remains as an endpoint path for older clients, but is no longer part of
 * file-based pre-sync: mobile dropped that pull and gets pregnancy fields from
 * member-assessment-history (UHIS-2292). See {@link #includedInFilePreSync()}.
 */
public enum PreSyncCollection {

    HOUSEHOLDS("households", true, true),

    MEMBERS("members", true, true),

    /**
     * Kept for the live {@code /offline-sync/pregnancy-info} path only. Not generated or served
     * from object storage.
     */
    PREGNANCY_INFO("pregnancy-info", true, false),

    FOLLOW_UPS("follow-ups", true, true),

    MEMBER_ASSESSMENT_HISTORY("member-assessment-history", false, true);

    private final String fileNameSegment;

    private final boolean supportsIncrementalMerge;

    private final boolean includedInFilePreSync;

    PreSyncCollection(String fileNameSegment, boolean supportsIncrementalMerge,
            boolean includedInFilePreSync) {
        this.fileNameSegment = fileNameSegment;
        this.supportsIncrementalMerge = supportsIncrementalMerge;
        this.includedInFilePreSync = includedInFilePreSync;
    }

    /**
     * Segment used in the stored object's key, matching the endpoint path so a file on disk is
     * obviously traceable to the call it serves.
     */
    public String fileNameSegment() {
        return fileNameSegment;
    }

    /**
     * Whether a nightly refresh can merge a delta onto the stored snapshot (true) or must rebuild
     * the whole slice each time because the upstream call has no delta semantics (false).
     */
    public boolean supportsIncrementalMerge() {
        return supportsIncrementalMerge;
    }

    /**
     * Whether this slice is generated, stored, and served as a pre-sync file. False for slices the
     * current mobile client no longer fetches (pregnancy-info).
     */
    public boolean includedInFilePreSync() {
        return includedInFilePreSync;
    }

    /**
     * Collections that participate in file-based pre-sync generation and serve.
     */
    public static PreSyncCollection[] filePreSyncValues() {
        return Arrays.stream(values())
                .filter(PreSyncCollection::includedInFilePreSync)
                .toArray(PreSyncCollection[]::new);
    }
}
