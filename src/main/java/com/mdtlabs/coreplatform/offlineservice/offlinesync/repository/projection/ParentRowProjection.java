package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

/**
 * The parent row that carried a child row through the first sync, found by shared request_id: a
 * MemberAssessmentFollowUpMap row for an Assessment, a HouseholdMemberMap row for a HouseholdMember.
 */
public interface ParentRowProjection {

    String getRequestId();

    Long getId();
}
