package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

/**
 * Projection for household/member/household-id mapping by member reference IDs.
 */
public interface HouseholdMemberReferenceDataProjection {

    String getReferenceId();

    String getHouseholdReferenceId();

    String getMemberId();

    String getHouseholdId();
}
