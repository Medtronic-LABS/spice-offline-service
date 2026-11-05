package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import java.util.Date;

import com.mdtlabs.coreplatform.commonservice.common.audit.RestrictAudit;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;

/**
 * One RabbitMQ message that belongs to an offline_sync row. Written in the same transaction as that
 * row and published later, so a broker outage cannot leave the row saved with no message.
 */
@Data
@Entity
@RestrictAudit
@Table(name = Constants.TABLE_OFFLINE_SYNC_OUTBOX)
public class OfflineSyncOutbox {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "offline_sync_id", nullable = false)
    private Long offlineSyncId;

    @Column(name = "message_body", columnDefinition = "text")
    private String messageBody;

    @Column(name = "trace_id")
    private String traceId;

    @Column(name = "txn_id")
    private String txnId;

    @Column(name = "destination", nullable = false)
    private String destination;

    @Column(name = "publish_status", nullable = false, length = 16)
    private String publishStatus;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "next_retry_at")
    private Date nextRetryAt;

    @Column(name = "created_at", nullable = false)
    private Date createdAt;

    @Column(name = "updated_at", nullable = false)
    private Date updatedAt;

    @Column(name = "published_at")
    private Date publishedAt;

    @Column(name = "last_error", length = 1000)
    private String lastError;
}
