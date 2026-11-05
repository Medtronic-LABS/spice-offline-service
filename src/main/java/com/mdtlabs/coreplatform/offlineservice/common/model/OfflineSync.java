package com.mdtlabs.coreplatform.offlineservice.common.model;

import com.mdtlabs.coreplatform.commonservice.common.FieldConstants;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.commonservice.common.TableConstants;
import com.mdtlabs.coreplatform.commonservice.common.audit.RestrictAudit;
import com.mdtlabs.coreplatform.commonservice.common.model.entity.BaseEntity;
import com.vladmihalcea.hibernate.type.json.JsonBinaryType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.hibernate.annotations.Type;

import java.util.Date;
import java.util.Map;

@Data
@EqualsAndHashCode(callSuper = false)
@Entity
@RestrictAudit
@Table(name = TableConstants.TABLE_OFFLINE_SYNC)
public class OfflineSync extends BaseEntity {

    private static final long serialVersionUID = 1L;

    @Column(name = FieldConstants.TYPE)
    private String type;

    @Column(name = FieldConstants.REQUEST_DATA, columnDefinition = "jsonb")
    @Type(value = JsonBinaryType.class)
    private Map<String, Object> requestData;

    @Column(name = FieldConstants.REQUEST_ID)
    private String requestId;

    @Column(name = FieldConstants.REQUEST_TIME)
    private Date requestTime;

    @Column(name = FieldConstants.REFERENCE_ID)
    private String referenceId;

    @Column(name = FieldConstants.TXN_ID, nullable = true)
    private String txnId;

    @Column(name = FieldConstants.FHIR_ID)
    private String fhirId;

    @Column(name = FieldConstants.STATUS)
    private String status;

    @Column(name = FieldConstants.RETRY_ATTEMPTS)
    private Integer retryAttempts = 0;

    /**
     * How many manual retries an admin has queued for this row, over its whole lifetime. Unlike
     * {@link #retryAttempts} - the automatic budget, which {@code claimForRetry} resets to 0 on every claim -
     * this is never reset, so {@code status = Success} with a non-zero count identifies a row that only
     * succeeded because somebody retried it by hand. Primitive {@code int} on purpose: the column is
     * {@code NOT NULL DEFAULT 0}, and a primitive cannot unbox to an NPE the way {@code retryAttempts} can.
     */
    @Column(name = FieldConstants.MANUAL_RETRY_COUNT, nullable = false)
    private int manualRetryCount;

    @Column(name = FieldConstants.ERROR_MESSAGE)
    private String errorMessage;

    @Column(name = FieldConstants.APP_VERSION)
    private String appVersion;

    @Column(name = FieldConstants.DEVICE_ID)
    private String deviceId;

    /**
     * Lease timestamp for the consumer that is handling this row. Null means nobody holds it.
     * A timestamp older than the processing lease can be taken by another delivery. Cleared when
     * this consumer still owns the row and it is still InProgress, so a retry can claim it.
     * The sweeper ignores a timestamp newer than its stuck threshold.
     */
    @Column(name = Constants.COLUMN_PROCESSING_STARTED_AT)
    private Date processingStartedAt;

}
