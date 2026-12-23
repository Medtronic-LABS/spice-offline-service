package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.mdtlabs.coreplatform.offlineservice.common.dto.AncResultDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncResponseDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.service.impl.PreSyncPayloadMerger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Covers the rules that decide what a nightly refresh keeps, replaces and drops from a
 * pre-generated first-sync payload.
 */
class PreSyncPayloadMergerTest {

    private final PreSyncPayloadMerger merger = new PreSyncPayloadMerger();

    @Test
    void updatesExistingHouseholdInsteadOfDuplicatingIt() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setHouseholds(new ArrayList<>(List.of(household("hh-1", "Old name"), household("hh-2", "Second"))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setHouseholds(List.of(household("hh-1", "New name"), household("hh-3", "Third")));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(3, merged.getHouseholds().size());
        assertEquals("New name", merged.getHouseholds().stream()
                .filter(household -> "hh-1".equals(household.getId())).findFirst().orElseThrow().getName());
    }

    @Test
    void retainsDeactivatedMemberRatherThanDroppingIt() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setMembers(new ArrayList<>(List.of(member("m-1", Boolean.TRUE))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setMembers(List.of(member("m-1", Boolean.FALSE)));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(1, merged.getMembers().size());
        assertFalse(merged.getMembers().getFirst().getIsActive());
    }

    /**
     * A superseded follow-up is soft-deleted downstream and therefore absent from the delta, with
     * no tombstone to act on - taking open follow-ups from the delta only is what removes it.
     */
    @Test
    void dropsFollowUpThatNoLongerAppearsInTheDelta() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setFollowUps(new ArrayList<>(List.of(followUp(1L, Boolean.FALSE), followUp(2L, Boolean.FALSE))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUps(List.of(followUp(2L, Boolean.FALSE), followUp(3L, Boolean.FALSE)));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(List.of(2L, 3L), merged.getFollowUps().stream().map(FollowUpDTO::getId).toList());
    }

    /**
     * UHIS-4031: a follow-up completed after the file was built arrives in the delta as completed and
     * replaces its open entry, so it is listed once, as completed.
     */
    @Test
    void replacesOpenFollowUpWithItsCompletedVersionFromTheDelta() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setFollowUps(new ArrayList<>(List.of(followUp(1L, Boolean.FALSE))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUps(List.of(followUp(1L, Boolean.TRUE), followUp(2L, Boolean.FALSE)));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(List.of(1L, 2L), merged.getFollowUps().stream().map(FollowUpDTO::getId).toList());
        assertEquals(Boolean.TRUE, merged.getFollowUps().getFirst().getIsCompleted());
    }

    /** UHIS-4031: completed follow-ups in the file are kept, since the delta only has those completed since. */
    @Test
    void keepsStoredCompletedFollowUpsThatAreNotInTheDelta() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setFollowUps(new ArrayList<>(List.of(followUp(1L, Boolean.TRUE), followUp(2L, Boolean.FALSE))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUps(List.of(followUp(2L, Boolean.FALSE), followUp(3L, Boolean.TRUE)));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(List.of(1L, 2L, 3L), merged.getFollowUps().stream().map(FollowUpDTO::getId).toList());
    }

    /** The delta's copy wins when a completed follow-up is in both, e.g. a call was added since. */
    @Test
    void takesCompletedFollowUpFromTheDeltaWhenInBoth() {
        FollowUpDTO stored = followUp(1L, Boolean.TRUE);
        FollowUpDTO fresh = followUp(1L, Boolean.TRUE);
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setFollowUps(new ArrayList<>(List.of(stored)));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUps(List.of(fresh));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(1, merged.getFollowUps().size());
        assertSame(fresh, merged.getFollowUps().getFirst());
    }

    /** Several nightly merges in a row keep the history and list each follow-up once. */
    @Test
    void keepsHistoryAcrossSeveralMerges() {
        OfflineSyncResponseDTO file = new OfflineSyncResponseDTO();
        file.setFollowUps(new ArrayList<>(List.of(followUp(1L, Boolean.TRUE), followUp(2L, Boolean.FALSE))));
        OfflineSyncResponseDTO night1 = new OfflineSyncResponseDTO();
        night1.setFollowUps(List.of(followUp(2L, Boolean.TRUE), followUp(3L, Boolean.FALSE)));
        OfflineSyncResponseDTO night2 = new OfflineSyncResponseDTO();
        night2.setFollowUps(List.of(followUp(3L, Boolean.FALSE)));

        OfflineSyncResponseDTO merged = merger.merge(merger.merge(file, night1), night2);

        assertEquals(List.of(1L, 2L, 3L), merged.getFollowUps().stream().map(FollowUpDTO::getId).toList());
        assertEquals(List.of(Boolean.TRUE, Boolean.TRUE, Boolean.FALSE),
                merged.getFollowUps().stream().map(FollowUpDTO::getIsCompleted).toList());
    }

    @Test
    void treatsEmptyFollowUpListAsNothingOpen() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setFollowUps(new ArrayList<>(List.of(followUp(1L, Boolean.FALSE), followUp(2L, Boolean.TRUE))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUps(Collections.emptyList());

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(List.of(2L), merged.getFollowUps().stream().map(FollowUpDTO::getId).toList());
    }

    @Test
    void keepsStoredFollowUpsWhenCollectionIsAbsentForThisRole() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setFollowUps(new ArrayList<>(List.of(followUp(1L, Boolean.FALSE))));

        OfflineSyncResponseDTO merged = merger.merge(base, new OfflineSyncResponseDTO());

        assertEquals(List.of(1L), merged.getFollowUps().stream().map(FollowUpDTO::getId).toList());
    }

    @Test
    void keysPregnancyInfoOnMemberAndEpisodeTogether() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setPregnancyInfos(new ArrayList<>(List.of(pregnancyInfo("m-1", "ep-1"))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        // Same episode id under a different member must not overwrite the first.
        delta.setPregnancyInfos(List.of(pregnancyInfo("m-2", "ep-1"), pregnancyInfo("m-1", "ep-1")));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(2, merged.getPregnancyInfos().size());
    }

    @Test
    void replacesAncResultPerMember() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        base.setAncResults(new ArrayList<>(List.of(ancResult("m-1", "old"))));
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setAncResults(List.of(ancResult("m-1", "new")));

        OfflineSyncResponseDTO merged = merger.merge(base, delta);

        assertEquals(1, merged.getAncResults().size());
        assertEquals("new", merged.getAncResults().getFirst().getSmartAncContactDetails());
    }

    @Test
    void replacesFollowUpCriteriaWholesaleAndFallsBackToStored() {
        OfflineSyncResponseDTO base = new OfflineSyncResponseDTO();
        FollowUpCriteria stored = new FollowUpCriteria();
        base.setFollowUpCriteria(stored);
        FollowUpCriteria fresh = new FollowUpCriteria();
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUpCriteria(fresh);

        assertSame(fresh, merger.merge(base, delta).getFollowUpCriteria());
        assertSame(stored, merger.merge(base, new OfflineSyncResponseDTO()).getFollowUpCriteria());
    }

    @Test
    void doesNotStampLastSyncTime() {
        OfflineSyncResponseDTO merged = merger.merge(new OfflineSyncResponseDTO(), new OfflineSyncResponseDTO());

        assertNull(merged.getLastSyncTime());
    }

    @Test
    void treatsDeltaWithNoCollectionsAsNoOp() {
        assertTrue(merger.isNoOpDelta(new OfflineSyncResponseDTO()));
        assertTrue(merger.isNoOpDelta(null));
    }

    /**
     * An empty-but-present follow-up list still has to clear whatever the file holds, so it cannot
     * be skipped without reading the file.
     */
    @Test
    void doesNotTreatPresentButEmptyFollowUpsAsNoOp() {
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setFollowUps(Collections.emptyList());

        assertFalse(merger.isNoOpDelta(delta));
    }

    @Test
    void treatsAnyDataAsNotNoOp() {
        OfflineSyncResponseDTO delta = new OfflineSyncResponseDTO();
        delta.setMembers(List.of(member("m-1", Boolean.TRUE)));

        assertFalse(merger.isNoOpDelta(delta));
    }

    private HouseholdDTO household(String id, String name) {
        HouseholdDTO household = new HouseholdDTO();
        household.setId(id);
        household.setName(name);
        return household;
    }

    private HouseholdMemberDTO member(String id, Boolean isActive) {
        HouseholdMemberDTO member = new HouseholdMemberDTO();
        member.setId(id);
        member.setIsActive(isActive);
        return member;
    }

    private FollowUpDTO followUp(Long id, Boolean isCompleted) {
        FollowUpDTO followUp = new FollowUpDTO();
        followUp.setId(id);
        followUp.setIsCompleted(isCompleted);
        return followUp;
    }

    private PregnancyInfo pregnancyInfo(String memberId, String episodeId) {
        PregnancyInfo pregnancyInfo = new PregnancyInfo();
        pregnancyInfo.setHouseholdMemberId(memberId);
        pregnancyInfo.setPregnancyEpisodeId(episodeId);
        return pregnancyInfo;
    }

    private AncResultDTO ancResult(String memberId, String contactDetails) {
        AncResultDTO ancResult = new AncResultDTO();
        ancResult.setMemberId(memberId);
        ancResult.setSmartAncContactDetails(contactDetails);
        return ancResult;
    }

}
