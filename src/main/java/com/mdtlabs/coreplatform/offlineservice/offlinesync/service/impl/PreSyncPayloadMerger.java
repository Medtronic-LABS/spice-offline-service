package com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import org.springframework.stereotype.Component;

import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientDetailsDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;

/**
 * <p>
 * Folds an incremental sync response into a previously generated payload, so the nightly job can
 * refresh a pre-built first-sync file without re-pulling everything.
 * </p>
 * <p>
 * Collections are upserted by entity identity, mirroring the mobile client's own
 * {@code OnConflictStrategy.REPLACE} DAO behavior, with one deliberate exception: open follow-ups
 * are taken from the delta only, and only completed ones are kept from the stored payload. See
 * {@link #resolveFollowUps}.
 * </p>
 * <p>
 * Pure function of its inputs - no S3, no Feign, no persistence - so the merge rules can be tested
 * in isolation.
 * </p>
 */
@Component
public class PreSyncPayloadMerger {

    /**
     * Merges {@code delta} into {@code base} and returns the combined payload. Neither argument is
     * mutated. {@code lastSyncTime} is left unset - the caller stamps it with the assembly time.
     *
     * @param base  the previously generated payload read back from storage
     * @param delta the incremental response covering changes since the base was generated
     * @return the refreshed payload
     */
    public OfflineSyncResponseDTO merge(OfflineSyncResponseDTO base, OfflineSyncResponseDTO delta) {
        if (Objects.isNull(base)) {
            return delta;
        }
        if (Objects.isNull(delta)) {
            return base;
        }
        OfflineSyncResponseDTO merged = new OfflineSyncResponseDTO();
        merged.setHouseholds(upsert(base.getHouseholds(), delta.getHouseholds(), HouseholdDTO::getId));
        merged.setMembers(upsert(base.getMembers(), delta.getMembers(), HouseholdMemberDTO::getId));
        merged.setPregnancyInfos(upsert(base.getPregnancyInfos(), delta.getPregnancyInfos(),
                PreSyncPayloadMerger::pregnancyInfoKey));
        merged.setPatientDetails(upsert(base.getPatientDetails(), delta.getPatientDetails(),
                PatientDetailsDTO::getId));
        merged.setAncResults(upsert(base.getAncResults(), delta.getAncResults(), AncResultDTO::getMemberId));
        merged.setFollowUps(resolveFollowUps(base.getFollowUps(), delta.getFollowUps()));
        merged.setFollowUpCriteria(Objects.nonNull(delta.getFollowUpCriteria())
                ? delta.getFollowUpCriteria()
                : base.getFollowUpCriteria());
        return merged;
    }

    /**
     * Follow-ups keep the completed ones from the base and take everything else from the delta,
     * matched by id (UHIS-4031: a first sync returns completed follow-ups with their calls, so the
     * phone can count past calls).
     * <p>
     * The incremental follow-up window re-emits *every* currently-open register on every call (a
     * follow-up falls due through the passage of time, which never touches the row), plus every
     * register completed since the base was built. So the delta is authoritative for open follow-ups:
     * an open base follow-up missing from the delta was deleted (a soft-deleted register never appears
     * in any response) and is dropped. A follow-up completed since the base was built arrives in the
     * delta as completed and replaces its open base entry, so it is listed once.
     * <p>
     * Completed base follow-ups are kept: the delta only carries those completed since the base was
     * built. The one case a merge cannot see is a completed follow-up that is later deleted; it stays
     * in the file until the next full rebuild.
     * <p>
     * An empty delta list is still authoritative - it means nothing is open and nothing was completed
     * since the base was built. Only a {@code null} (collection absent, e.g. skipped for this role)
     * falls back to the base.
     */
    private List<FollowUpDTO> resolveFollowUps(List<FollowUpDTO> base, List<FollowUpDTO> delta) {
        if (Objects.isNull(delta)) {
            return base;
        }
        Map<String, FollowUpDTO> byId = new LinkedHashMap<>();
        if (Objects.nonNull(base)) {
            base.stream()
                    .filter(followUp -> Boolean.TRUE.equals(followUp.getIsCompleted()))
                    .forEach(followUp -> byId.put(String.valueOf(followUp.getId()), followUp));
        }
        delta.forEach(followUp -> byId.put(String.valueOf(followUp.getId()), followUp));
        return new ArrayList<>(byId.values());
    }

    /**
     * Base entries first, then delta entries of the same identity replace them, preserving order so
     * the payload stays stable between runs. Keying through a map also guarantees the output holds
     * no duplicate identities - the mobile household table has no unique index on its id, so a
     * duplicated record there would be silently resolved to an arbitrary one rather than rejected.
     * <p>
     * Identities are compared as strings, so records with a null identity collapse into a single
     * entry rather than accumulating without bound; such records are indistinguishable from one
     * another anyway.
     */
    private <T> List<T> upsert(List<T> base, List<T> delta, Function<T, Object> identity) {
        if (isEmpty(delta)) {
            return base;
        }
        Map<String, T> byIdentity = new LinkedHashMap<>();
        if (Objects.nonNull(base)) {
            base.forEach(item -> byIdentity.put(String.valueOf(identity.apply(item)), item));
        }
        delta.forEach(item -> byIdentity.put(String.valueOf(identity.apply(item)), item));
        return new ArrayList<>(byIdentity.values());
    }

    /**
     * A pregnancy episode is identified by member plus episode, matching the dedup key the V2
     * pregnancy path already uses - episode id alone is not unique across members.
     */
    private static String pregnancyInfoKey(PregnancyInfo pregnancyInfo) {
        return pregnancyInfo.getHouseholdMemberId() + "::" + pregnancyInfo.getPregnancyEpisodeId();
    }

    private boolean isEmpty(Collection<?> collection) {
        return Objects.isNull(collection) || collection.isEmpty();
    }

    /**
     * True when this delta cannot change the stored payload, so the nightly job can skip reading,
     * merging and rewriting the file entirely and only advance the cursor.
     * <p>
     * Note the follow-up check is for {@code null}, not emptiness: because follow-ups are replaced
     * rather than merged, a present-but-empty list is a meaningful instruction ("nothing is open")
     * that must clear whatever the file still holds. Only an absent collection - skipped for this
     * role - leaves the stored follow-ups untouched and is therefore safe to skip on.
     * <p>
     * {@code followUpCriteria} is intentionally ignored: it is a small singleton of thresholds that
     * every response carries, so counting it would make this answer "not a no-op" every time.
     */
    public boolean isNoOpDelta(OfflineSyncResponseDTO delta) {
        return Objects.isNull(delta)
                || (Objects.isNull(delta.getFollowUps())
                && isEmpty(delta.getHouseholds())
                && isEmpty(delta.getMembers())
                && isEmpty(delta.getPregnancyInfos())
                && isEmpty(delta.getPatientDetails())
                && isEmpty(delta.getAncResults()));
    }

}
