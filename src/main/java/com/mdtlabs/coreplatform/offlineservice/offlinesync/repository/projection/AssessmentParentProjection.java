package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

/**
 * The MemberAssessmentFollowUpMap parent row that carried an Assessment row, found by shared request_id.
 */
public interface AssessmentParentProjection {

    String getRequestId();

    Long getId();
}
