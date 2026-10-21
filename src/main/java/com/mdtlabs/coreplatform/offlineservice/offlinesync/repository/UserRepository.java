package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository;

import java.util.Collection;
import java.util.List;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import com.mdtlabs.coreplatform.commonservice.common.model.entity.User;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.PreSyncCandidateProjection;
import com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection.UserSummaryProjection;

/**
 * <p>
 * This is the repository class for communicate link between server side and
 * database. This class used to perform all the role module action in database.
 * In query annotation (nativeQuery = true) the below query perform like SQL.
 * Otherwise its perform like HQL default value for nativeQuery FALSE
 * </p>
 *
 * @author VigneshKumar
 * @since Aug 26, 2022
 */
@Repository
public interface UserRepository extends JpaRepository<User, Long> {

    /**
     * Village scope for pre-gen must match what mobile sends on first sync today: non-deleted
     * {@code shasthya_shebika} and {@code ss_sub_village} rows, including inactive ones.
     * Filtering {@code is_active=true} only produced a smaller set (e.g. 8 vs 11 for SK
     * 1313053797), which made {@code villageIdsHash} miss and forced live assembly.
     * Soft-deleted rows stay excluded. (UHIS-2494 active-only mobile alignment is not product-approved.)
     */
    String PRE_SYNC_CANDIDATE_FROM = " from \"user\" u"
            + " join shasthya_shebika ss on ss.shasthya_kormi_id = u.id"
            + " and ss.is_deleted = false"
            + " join ss_sub_village ssv on ssv.shasthya_shebika_id = ss.id"
            + " and ssv.is_deleted = false"
            + " join user_role ur on ur.user_id = u.id"
            + " join role r on r.id = ur.role_id and r.is_active = true and r.is_deleted = false"
            + " where u.is_active = true and u.is_deleted = false";

    String GET_PRE_SYNC_CANDIDATES = "select u.id as userId, u.username as username,"
            + " string_agg(distinct cast(ssv.sub_village_id as text), ',') as villageIds,"
            + " (array_agg(r.name order by r.id))[1] as roleName,"
            + " (array_agg(r.app_types[1] order by r.id))[1] as appType"
            + PRE_SYNC_CANDIDATE_FROM
            + " group by u.id, u.username order by u.id";

    String COUNT_PRE_SYNC_CANDIDATES = "select count(distinct u.id)" + PRE_SYNC_CANDIDATE_FROM;

    /**
     * <p>
     *     To get the activated user details by using userId.
     * </p>
     *
     * @param id    user id.
     * @return User     user details
     */
    String GET_ORGANIZATION_IDS_BY_USER_ID = "select o.id from User u join u.organizations o"
            + " where u.id = :userId and u.isDeleted = false";

    User findByIdAndIsDeletedFalse(Long id);

    /**
     * Fetches the ids of the organizations linked to a user without loading the lazy
     * {@code User.organizations} collection, which is not readable once the repository call returns.
     *
     * @param userId the user id
     * @return the linked organization ids; empty when the user is missing or deleted
     */
    @Query(GET_ORGANIZATION_IDS_BY_USER_ID)
    List<Long> findOrganizationIdsByUserId(@Param(Constants.USER_ID) Long userId);

    /**
     * <p>
     * Lists every active user the nightly pre-generation job can build a first-sync payload for,
     * with the role and app type that payload must be assembled under.
     * </p>
     * <p>
     * <b>The ids returned are {@code sub_village} ids, despite the {@code villageIds} alias.</b>
     * That alias matches what the sync API calls the field, and it is what the resource identifiers
     * on FHIR households and members are actually built from. This is a genuine trap: the
     * {@code user_village} join table holds {@code village} ids, which live in a completely
     * separate id space - passing those produces a request that matches no data at all and yields
     * a payload of empty collections rather than an error.
     * </p>
     * <p>
     * Scope comes from the explicit Shasthya Shebika assignment ({@code shasthya_shebika} ->
     * {@code ss_sub_village}), not from every sub-village under the user's village. The two differ:
     * a user assigned 12 sub-villages may sit under a village containing 23, and widening to the
     * village would hand them patient records they are not assigned to.
     * Inactive (but not soft-deleted) SS / assignment rows are included so the generated
     * {@code villageIds} hash matches the list mobile still sends on sync.
     * </p>
     * <p>
     * A consequence of that join is that only users with such an assignment are returned. Roles
     * scoped some other way (PO/FO/CHCP, whose members are scoped by creating user rather than by
     * village) produce no rows and simply get no pre-generated file - they fall back to live
     * assembly, which is always correct.
     * </p>
     * <p>
     * Where a user holds several roles the lowest-id role wins, so the choice is at least
     * deterministic across runs; the request-driven path takes the first role off the session
     * context, which has no defined order either.
     * </p>
     * <p>
     * Paginated deliberately: this walks the entire active user base, so it must not be loaded
     * into memory at once.
     * </p>
     *
     * @param pageable page to fetch; pass unsorted, the query orders by user id for stable paging
     * @return one row per user, with the assigned sub-village ids comma-separated
     */
    @Query(value = GET_PRE_SYNC_CANDIDATES, countQuery = COUNT_PRE_SYNC_CANDIDATES, nativeQuery = true)
    Page<PreSyncCandidateProjection> findPreSyncCandidates(Pageable pageable);

    /**
     * Username and role names for the given users, one row per user (a user with several roles gets them
     * comma-separated), so a listing of Failed rows can show who synced each one.
     *
     * @param ids user ids
     * @return one row per existing user
     */
    @Query(value = "select u.id as userId, u.username as username,"
            + " string_agg(distinct r.name, ',') as roles"
            + " from \"user\" u"
            + " left join user_role ur on ur.user_id = u.id"
            + " left join role r on r.id = ur.role_id and r.is_deleted = false"
            + " where u.id in (:ids) group by u.id, u.username", nativeQuery = true)
    List<UserSummaryProjection> findUserSummaries(@Param("ids") Collection<Long> ids);

}
