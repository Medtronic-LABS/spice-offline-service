package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.HouseholdMemberReferenceDataProjection;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

import java.util.List;

/**
 * <p>
 * This class is a repository class to perform operation on offline sync repositories
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Repository
public interface OfflineSyncRepository extends JpaRepository<OfflineSync, Long> {

    public static final String GET_OFFLINE_SYNC_BY_IDS = "select offlineSync from OfflineSync offlineSync "
            + "where offlineSync.id in (:ids) and offlineSync.isDeleted = false";

    public static final String GET_OFFLINE_SYNC = "select offlineSync from OfflineSync offlineSync"
            + " WHERE (COALESCE(:requestId) is null OR (offlineSync.requestId = :requestId))"
            + " AND (COALESCE(:userId) is null OR (offlineSync.createdBy = :userId))"
            + " AND (COALESCE(:statuses) is null OR (offlineSync.status in (:statuses)))"
            + " AND (COALESCE(:types) is null OR (offlineSync.type in (:types)))"
            + " AND offlineSync.isDeleted = false";

    public static final String GET_HH_DATA_BY_REFERENCE_IDS = "WITH input_refs AS ("
            + " SELECT trim(ref_id) AS ref_id, ord"
            + " FROM unnest(string_to_array(:referenceIds, ',')) WITH ORDINALITY AS t(ref_id, ord)"
            + " WHERE trim(ref_id) <> ''"
            + ")"
            + " SELECT"
            + " i.ref_id AS referenceId,"
            + " CASE"
            + " WHEN m.reference_id IS NOT NULL THEN m.request_data ->> 'householdReferenceId'"
            + " WHEN hh_input.reference_id IS NOT NULL THEN i.ref_id"
            + " ELSE NULL"
            + " END AS householdReferenceId,"
            + " CASE"
            + " WHEN m.reference_id IS NOT NULL THEN m.fhir_id"
            + " ELSE NULL"
            + " END AS memberId,"
            + " CASE"
            + " WHEN m.reference_id IS NOT NULL THEN hh_member.fhir_id"
            + " WHEN hh_input.reference_id IS NOT NULL THEN hh_input.fhir_id"
            + " ELSE NULL"
            + " END AS householdId"
            + " FROM input_refs i"
            + " LEFT JOIN LATERAL ("
            + " SELECT reference_id, fhir_id, request_data"
            + " FROM offline_sync m"
            + " WHERE m.reference_id = i.ref_id"
            + " AND m.type = 'HouseholdMember'"
            + " AND m.is_deleted = false"
            + " ORDER BY m.id DESC"
            + " LIMIT 1"
            + " ) m ON true"
            + " LEFT JOIN LATERAL ("
            + " SELECT reference_id, fhir_id"
            + " FROM offline_sync h"
            + " WHERE h.reference_id = i.ref_id"
            + " AND h.type = 'Household'"
            + " AND h.is_deleted = false"
            + " AND NOT EXISTS ("
            + " SELECT 1 FROM offline_sync mem_only"
            + " WHERE mem_only.reference_id = i.ref_id"
            + " AND mem_only.type = 'HouseholdMember'"
            + " AND mem_only.is_deleted = false"
            + " )"
            + " ORDER BY h.id DESC"
            + " LIMIT 1"
            + " ) hh_input ON true"
            + " LEFT JOIN LATERAL ("
            + " SELECT fhir_id"
            + " FROM offline_sync hh"
            + " WHERE m.reference_id IS NOT NULL"
            + " AND hh.reference_id = (m.request_data ->> 'householdReferenceId')"
            + " AND hh.type = 'Household'"
            + " AND hh.is_deleted = false"
            + " ORDER BY hh.id DESC"
            + " LIMIT 1"
            + " ) hh_member ON true"
            + " ORDER BY i.ord";

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByIdAndIsDeletedFalse(Long id);

    /**
     * Get offline sync requests based on ids.
     *
     * @param ids - Offline Sync IDS.
     * @return - Offline sync requests
     */
    @Query(value = GET_OFFLINE_SYNC_BY_IDS)
    public List<OfflineSync> findByIds(@Param(Constants.IDS) List<Long> ids);

    /**
     * Get offline sync requests based on id.
     *
     * @param id - ID of the offline sync request.
     * @return - Offline sync requests
     */
    public OfflineSync findByRequestIdAndReferenceIdAndType(String id, String referenceId, String type);

    /**
     * Get offline sync requests based on request.
     *
     * @param requestId - Request id.
     * @param userId - User id.
     * @param types - Types.
     * @param statuses - Statuses.
     * @return - List of Offline sync requests
     */
    @Query(value = GET_OFFLINE_SYNC)
    public List<OfflineSync> getOfflineSync(@Param(Constants.REQUEST_ID) String requestId,
                                             @Param(Constants.USER_ID) Long userId,
                                             @Param(Constants.TYPES) List<String> types,
                                             @Param(Constants.STATUSES) List<String> statuses);

    /**
     * Fetch household/member FHIR IDs for reference IDs. Type is inferred from {@code offline_sync}:
     * {@code HouseholdMember} rows use JSON {@code householdReferenceId}; {@code Household} rows
     * return {@code memberId} null and {@code householdReferenceId} equal to input.
     *
     * @param referenceIds comma-separated reference IDs (no commas inside an ID)
     * @return mapping rows preserving input order
     */
    @Query(value = GET_HH_DATA_BY_REFERENCE_IDS, nativeQuery = true)
    List<HouseholdMemberReferenceDataProjection> getHhDataByReferenceIds(@Param("referenceIds") String referenceIds);
}
