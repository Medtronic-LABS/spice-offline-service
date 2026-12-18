package com.mdtlabs.coreplatform.offlineservice.offlinesync.claim;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;

import org.hibernate.FlushMode;
import org.hibernate.Session;
import org.hibernate.boot.Metadata;
import org.hibernate.boot.spi.BootstrapContext;
import org.hibernate.engine.spi.SessionFactoryImplementor;
import org.hibernate.event.service.spi.EventListenerRegistry;
import org.hibernate.event.spi.EventType;
import org.hibernate.event.spi.PreUpdateEvent;
import org.hibernate.event.spi.PreUpdateEventListener;
import org.hibernate.integrator.spi.Integrator;
import org.hibernate.jpa.boot.spi.IntegratorProvider;
import org.hibernate.service.spi.SessionFactoryServiceRegistry;
import org.springframework.boot.hibernate.autoconfigure.HibernatePropertiesCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.model.OfflineSync;

/**
 * Which offline_sync row this thread owns, and the flush guard that stops a stale owner from
 * writing over a newer one. Besides the queued row it is processing, a consumer thread can hold nested
 * claims on the child rows (Assessment, HouseholdMember, FollowUp) it expands from that row; the same
 * guard covers them. This bean does not touch the entity manager, so Hibernate can register
 * it while the session factory is still being built.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnRabbitMqReliability
public class ProcessingClaimState implements PreUpdateEventListener {

    static final String LOCK_SQL = """
            SELECT 1 FROM offline_sync
            WHERE id = ? AND processing_started_at = ? AND status = ? AND is_deleted = false
            FOR UPDATE
            """;

    /**
     * Ownership of a nested claim is the exact lease timestamp this thread wrote; any takeover writes a new one.
     * Status is deliberately not part of it: a child is saved again after it reached Success / Failed, and that
     * second write is still the owner's.
     */
    static final String LOCK_NESTED_SQL = """
            SELECT 1 FROM offline_sync
            WHERE id = ? AND processing_started_at = ? AND is_deleted = false
            FOR UPDATE
            """;

    private static final String PROCESSING_STARTED_AT = "processingStartedAt";

    private final ThreadLocal<ActiveClaim> active = new ThreadLocal<>();
    private final ThreadLocal<Map<Long, ActiveClaim>> nested = new ThreadLocal<>();
    private final ThreadLocal<Boolean> checkingOwnership = ThreadLocal.withInitial(() -> Boolean.FALSE);

    @Bean
    HibernatePropertiesCustomizer processingClaimListener() {
        ProcessingClaimState listener = this;
        return properties -> properties.put("hibernate.integrator_provider",
                (IntegratorProvider) () -> List.of(new Integrator() {
                    @Override
                    public void integrate(Metadata metadata, BootstrapContext bootstrapContext,
                                          SessionFactoryImplementor sessionFactory) {
                        sessionFactory.getServiceRegistry().getService(EventListenerRegistry.class)
                                .appendListeners(EventType.PRE_UPDATE, listener);
                    }

                    @Override
                    public void disintegrate(SessionFactoryImplementor sessionFactory,
                                             SessionFactoryServiceRegistry serviceRegistry) {
                        // The listener is the Spring bean; nothing to release here.
                    }
                }));
    }

    void hold(long offlineSyncId, Date ownedAt) {
        active.set(new ActiveClaim(offlineSyncId, ownedAt, false));
    }

    ActiveClaim current() {
        return active.get();
    }

    void stop() {
        ActiveClaim claim = active.get();
        active.remove();
        close(claim);
        // A nested claim never outlives the delivery that took it; drop any left behind by an exception.
        Map<Long, ActiveClaim> children = nested.get();
        nested.remove();
        if (children != null) {
            children.values().forEach(ProcessingClaimState::close);
        }
    }

    ActiveClaim holdNested(long offlineSyncId, Date ownedAt) {
        Map<Long, ActiveClaim> children = nested.get();
        if (children == null) {
            children = new HashMap<>();
            nested.set(children);
        }
        ActiveClaim claim = new ActiveClaim(offlineSyncId, ownedAt, true);
        children.put(offlineSyncId, claim);
        return claim;
    }

    ActiveClaim nested(long offlineSyncId) {
        Map<Long, ActiveClaim> children = nested.get();
        return children == null ? null : children.get(offlineSyncId);
    }

    /** Stops renewing the nested claim and forgets it. The database lease is left as it is. */
    void stopNested(long offlineSyncId) {
        Map<Long, ActiveClaim> children = nested.get();
        if (children == null) {
            return;
        }
        close(children.remove(offlineSyncId));
        if (children.isEmpty()) {
            nested.remove();
        }
    }

    private static void close(ActiveClaim claim) {
        if (claim == null) {
            return;
        }
        claim.closed = true;
        if (claim.renewal != null) {
            claim.renewal.cancel(false);
        }
    }

    /** The claim this thread holds on the row being flushed, whether it is the queued row or a nested one. */
    private ActiveClaim ownedClaimFor(Object id) {
        ActiveClaim claim = active.get();
        if (claim != null && Long.valueOf(claim.offlineSyncId).equals(id)) {
            return claim;
        }
        Map<Long, ActiveClaim> children = nested.get();
        return children == null || !(id instanceof Long key) ? null : children.get(key);
    }

    /**
     * The listener contract is a veto flag; this listener never vetoes, it either passes or throws.
     */
    @SuppressWarnings("java:S3516")
    @Override
    public boolean onPreUpdate(PreUpdateEvent event) {
        if (!(event.getEntity() instanceof OfflineSync) || Boolean.TRUE.equals(checkingOwnership.get())) {
            return false;
        }
        ActiveClaim claim = ownedClaimFor(event.getId());
        if (claim == null) {
            return false;
        }
        synchronized (claim.monitor) {
            if (claim.lost || claim.closed) {
                throw new OfflineSyncProcessingClaim.StaleProcessingClaimException(claim.offlineSyncId);
            }
            if (!stillOwns(event, claim)) {
                claim.lost = true;
                throw new OfflineSyncProcessingClaim.StaleProcessingClaimException(claim.offlineSyncId);
            }
            pinLease(event, claim.ownedAt);
        }
        return false;
    }

    private boolean stillOwns(PreUpdateEvent event, ActiveClaim claim) {
        checkingOwnership.set(Boolean.TRUE);
        Session session = (Session) event.getSession();
        FlushMode previous = session.getHibernateFlushMode();
        session.setHibernateFlushMode(FlushMode.MANUAL);
        try {
            return session.doReturningWork(connection -> {
                try (PreparedStatement statement = connection.prepareStatement(
                        claim.nested ? LOCK_NESTED_SQL : LOCK_SQL)) {
                    statement.setLong(1, claim.offlineSyncId);
                    statement.setTimestamp(2, asTimestamp(claim.ownedAt));
                    if (!claim.nested) {
                        statement.setString(3, Constants.IN_PROGRESS);
                    }
                    try (ResultSet rows = statement.executeQuery()) {
                        return rows.next();
                    }
                } catch (SQLException exception) {
                    throw new IllegalStateException("Could not lock offline sync " + claim.offlineSyncId, exception);
                }
            });
        } finally {
            session.setHibernateFlushMode(previous);
            checkingOwnership.remove();
        }
    }

    private static void pinLease(PreUpdateEvent event, Date ownedAt) {
        String[] names = event.getPersister().getPropertyNames();
        Object[] state = event.getState();
        for (int index = 0; index < names.length; index++) {
            if (PROCESSING_STARTED_AT.equals(names[index])) {
                state[index] = ownedAt;
            }
        }
        ((OfflineSync) event.getEntity()).setProcessingStartedAt(ownedAt);
    }

    private static Timestamp asTimestamp(Date ownedAt) {
        return ownedAt instanceof Timestamp timestamp ? timestamp : new Timestamp(ownedAt.getTime());
    }

    static final class ActiveClaim {
        /** Guards the mutable lease fields shared by the worker thread and the renewal thread. */
        final Object monitor = new Object();
        final long offlineSyncId;
        /** A child row expanded from the queued row, rather than the queued row itself. */
        final boolean nested;
        Date ownedAt;
        boolean lost;
        boolean released;
        boolean releaseAttempted;
        volatile boolean closed;
        ScheduledFuture<?> renewal;

        private ActiveClaim(long offlineSyncId, Date ownedAt, boolean nested) {
            this.offlineSyncId = offlineSyncId;
            this.nested = nested;
            this.ownedAt = ownedAt;
        }
    }
}
