package com.mdtlabs.coreplatform.offlineservice.common.dto;

/**
 * What the nightly job did for one user. Reported per run so both the cost of the job and the
 * hit-rate of its skip paths stay visible - if skips turn out rare, the read-modify-write cycle
 * dominates and the stored file needs splitting per collection.
 */
public enum PreSyncOutcome {

    /** A file generated within the freshness window already existed; no work done. */
    SKIPPED_FRESH,

    /** The delta could not change the stored file, so it was never read or rewritten. */
    SKIPPED_NO_OP,

    /** The delta merged to byte-identical content, so the upload was skipped. */
    SKIPPED_UNCHANGED,

    /** The stored file was refreshed with merged delta content. */
    MERGED,

    /** The payload was assembled from scratch, discarding any previous file. */
    REBUILT,

    /** Generation failed for this user; the previous file, if any, is left in place. */
    FAILED
}
