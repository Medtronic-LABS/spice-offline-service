package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

/**
 * Fired inside the transaction that inserted pending outbox rows. The publisher listens after commit
 * so a message is never sent before the offline_sync row is durable.
 */
public record OfflineSyncOutboxPendingEvent() {

    /** Stable marker name. The event carries no row id. */
    public static final String NAME = "offline-sync-outbox-pending";
}
