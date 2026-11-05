package com.mdtlabs.coreplatform.offlineservice.producer;

import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.messaging.Message;

/**
 * A message the binder has accepted and the confirm that belongs to it.
 * {@code correlation} is absent when the message went to SQS only.
 */
public record DispatchedConfirm(CorrelationData correlation, Message<?> message, String destination) {
}
