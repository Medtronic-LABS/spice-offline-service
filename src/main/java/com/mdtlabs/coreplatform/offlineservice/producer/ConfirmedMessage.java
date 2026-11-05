package com.mdtlabs.coreplatform.offlineservice.producer;

import java.util.Map;

/**
 * One outbox payload handed to the broker. The publisher keeps the matching outbox row itself.
 */
public record ConfirmedMessage(String bindingName, String messageBody, String messageGroupId,
                               Map<String, Object> messageAttributes, String requestQueueURL) {
}
