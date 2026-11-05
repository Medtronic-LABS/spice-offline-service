package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import com.mdtlabs.coreplatform.offlineservice.reliability.ConditionalOnRabbitMqReliability;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * Inserts one pending outbox row in its own transaction. Kept separate from
 * {@link OfflineSyncOutboxService} so the Spring proxy applies: a unique-index collision rolls
 * back only this insert and propagates to the caller.
 */
@Service
@ConditionalOnRabbitMqReliability
public class OfflineSyncOutboxInserter {

    private final OfflineSyncOutboxRepository outboxRepository;
    private final ApplicationEventPublisher eventPublisher;

    public OfflineSyncOutboxInserter(OfflineSyncOutboxRepository outboxRepository,
                                     ApplicationEventPublisher eventPublisher) {
        this.outboxRepository = outboxRepository;
        this.eventPublisher = eventPublisher;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean insertIfAbsent(OfflineSyncOutbox outbox) {
        if (outboxRepository.existsByOfflineSyncIdAndPublishStatus(outbox.getOfflineSyncId(),
                Constants.OUTBOX_PENDING)) {
            return false;
        }
        outboxRepository.save(outbox);
        eventPublisher.publishEvent(new OfflineSyncOutboxPendingEvent());
        return true;
    }
}
