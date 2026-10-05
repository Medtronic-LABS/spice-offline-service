package com.mdtlabs.coreplatform.offlineservice.common.model;

import java.util.Date;

import com.mdtlabs.coreplatform.commonservice.common.FieldConstants;
import com.mdtlabs.coreplatform.commonservice.common.TableConstants;
import com.mdtlabs.coreplatform.commonservice.common.audit.RestrictAudit;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.BaseEntity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * <p>
 * Cache-state record for the pre-generated first-time-sync payload file held in object storage
 * (S3 or GCS), one row per user+collection, keyed by username.
 * </p>
 * <p>
 * Deliberately separate from {@code OfflineSyncLog}: that table is an append-only audit trail of
 * individual sync requests whose user identity comes from {@code BaseEntity.createdBy}, which is
 * resolved from {@code UserContextHolder} at construction time and therefore evaluates to
 * {@code Constants.ZERO} on a scheduler thread. This entity is written by the nightly job, so it
 * carries the target user explicitly instead.
 * </p>
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Entity
@RestrictAudit
@Table(name = TableConstants.TABLE_PRE_SYNC_FILE)
public class PreSyncFile extends BaseEntity {

    private static final long serialVersionUID = 1L;

    @Column(name = FieldConstants.USERNAME, nullable = false)
    private String username;

    /**
     * Which slice of the sync payload this row describes. A first sync is fetched as four
     * independent calls, so state is tracked per (username, collection) rather than per user -
     * each slice is refreshed, skipped and served on its own.
     */
    @Column(name = FieldConstants.COLLECTION, nullable = false)
    private String collection;

    @Column(name = FieldConstants.USER_ID)
    private Long userId;

    /**
     * Object key in the configured bucket (S3 or GCS). Column is still named {@code s3_key} in the
     * database for backward compatibility.
     */
    @Column(name = FieldConstants.CLOUD_BUCKET_KEY)
    private String cloudBucketKey;

    /**
     * When the payload was assembled. Serves double duty: the delta cursor for the next nightly
     * refresh, and the {@code lastSyncTime} handed to the client on a cache hit - the client stores
     * that value and echoes it back on its next incremental sync, so it must reflect assembly time
     * rather than the time the file happened to be served.
     */
    @Column(name = FieldConstants.GENERATED_AT)
    private Date generatedAt;

    @Column(name = FieldConstants.LAST_FULL_REBUILD_AT)
    private Date lastFullRebuildAt;

    /**
     * Scope snapshot the file was built under. A change to any of these invalidates the baseline
     * in a way incremental deltas cannot repair, so it forces a full rebuild.
     */
    @Column(name = FieldConstants.VILLAGE_IDS_HASH)
    private String villageIdsHash;

    @Column(name = FieldConstants.ROLE_NAME)
    private String roleName;

    @Column(name = FieldConstants.APP_TYPE)
    private String appType;

    @Column(name = FieldConstants.STATUS)
    private String status;

    @Column(name = FieldConstants.ERROR_MESSAGE)
    private String errorMessage;

}
