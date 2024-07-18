package com.mdtlabs.coreplatform.offlineservice.common.model;

import com.mdtlabs.coreplatform.commonservice.common.FieldConstants;
import com.mdtlabs.coreplatform.commonservice.common.TableConstants;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.BaseEntity;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.Data;

import java.util.Date;

/**
 * <p>
 * This is a entity class for offline sync log.
 * </p>
 *
 * @author Praveen Created on July 03, 2024.
 */
@Data
@Entity
@Table(name = TableConstants.TABLE_OFFLINE_SYNC_LOG)
public class OfflineSyncLog extends BaseEntity {

    private static final long serialVersionUID = 1L;

    @Column(name = FieldConstants.USER_ID)
    private Long userId;

    @Column(name = FieldConstants.APP_VERSION)
    private String appVersion;

    @Column(name = FieldConstants.LAST_SYNC_TIME)
    private Date lastSyncTime;

}
