package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.List;

/**
 * One user the nightly pre-generation job should maintain a first-sync file for, carrying the four
 * inputs the payload assembly needs. A scheduler thread has no session to read role/appType from,
 * so they are resolved up front from the user's role.
 *
 * @param userId     the user's id, also used to scope downstream FHIR reads to their district
 * @param username   the cache key for the stored file
 * @param villageIds the villages the payload is scoped to
 * @param roleName   decides which collections the payload includes
 * @param appType    selects the community vs non-community assembly branch
 */
public record PreSyncCandidate(Long userId, String username, List<String> villageIds, String roleName,
                               String appType) {
}
