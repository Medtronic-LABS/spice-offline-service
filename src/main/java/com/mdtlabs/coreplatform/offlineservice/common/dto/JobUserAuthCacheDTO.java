package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Redis-cached value for the shared JOB_USER identity: the bearer token plus the most recently
 * minted internal assertion and when it was minted, stored together under one key/TTL so a
 * refreshed assertion is always paired with the token it was minted against.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class JobUserAuthCacheDTO {

    private String bearerToken;

    private String internalAssertion;

    private long assertionMintedAtEpochMillis;
}
