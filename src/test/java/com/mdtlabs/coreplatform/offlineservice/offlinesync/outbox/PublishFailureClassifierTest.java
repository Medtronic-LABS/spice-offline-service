package com.mdtlabs.coreplatform.offlineservice.offlinesync.outbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpIOException;
import org.springframework.integration.MessageTimeoutException;
import org.springframework.messaging.MessageDeliveryException;
import org.springframework.messaging.support.MessageBuilder;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

class PublishFailureClassifierTest {

    private final PublishFailureClassifier classifier = new PublishFailureClassifier();

    @Test
    void connectionFailuresAreRetriedAndAbortTheBatch() {
        assertEquals(PublishFailureClassifier.Kind.CONNECTION,
                classifier.classify(new RuntimeException(new UnknownHostException("rabbitmq"))));
        assertEquals(PublishFailureClassifier.Kind.CONNECTION,
                classifier.classify(new RuntimeException(new ConnectException("Connection refused"))));
        assertEquals(PublishFailureClassifier.Kind.CONNECTION,
                classifier.classify(new RuntimeException(new NoRouteToHostException("No route to host"))));
        assertTrue(classifier.abortsBatch(PublishFailureClassifier.Kind.CONNECTION));
        assertFalse(classifier.failsPermanently(PublishFailureClassifier.Kind.CONNECTION, 100, 8));
    }

    @Test
    void aSocketConnectTimeoutIsAConnectionFailureThatAbortsTheBatch() {
        // What StreamBridge.send surfaces when RABBIT_MQ_CONNECTION_TIMEOUT expires: Spring AMQP translates the
        // SocketTimeoutException (an IOException) into an AmqpIOException, wrapped again by the binder.
        RuntimeException connectTimeout = new MessageDeliveryException(MessageBuilder.withPayload("body").build(),
                "failed to send Message to channel",
                new AmqpIOException(new SocketTimeoutException("Connect timed out")));

        assertEquals(PublishFailureClassifier.Kind.CONNECTION, classifier.classify(connectTimeout));
        assertEquals(PublishFailureClassifier.Kind.CONNECTION,
                classifier.classify(new SocketTimeoutException("connect timed out")));
        assertTrue(classifier.abortsBatch(classifier.classify(connectTimeout)));
        assertFalse(classifier.failsPermanently(PublishFailureClassifier.Kind.CONNECTION, 100, 8));
    }

    @Test
    void aReadTimeoutOnAnOpenSocketIsNotTreatedAsAConnectFailure() {
        assertEquals(PublishFailureClassifier.Kind.TRANSIENT,
                classifier.classify(new AmqpIOException(new SocketTimeoutException("Read timed out"))));
        assertEquals(PublishFailureClassifier.Kind.TRANSIENT,
                classifier.classify(new AmqpIOException(new SocketTimeoutException(null))));
    }

    @Test
    void nackReturnAndTimeoutAreDistinct() {
        assertEquals(PublishFailureClassifier.Kind.NACK,
                classifier.classify(new IllegalStateException("Negative publisher confirm received")));
        assertEquals(PublishFailureClassifier.Kind.RETURNED,
                classifier.classify(new IllegalStateException("Message was returned by the broker")));
        assertEquals(PublishFailureClassifier.Kind.TIMEOUT,
                classifier.classify(new MessageTimeoutException("Timed out awaiting publisher confirm")));
        assertTrue(classifier.abortsBatch(PublishFailureClassifier.Kind.TIMEOUT));
        assertFalse(classifier.abortsBatch(PublishFailureClassifier.Kind.NACK));
    }

    @Test
    void nackStopsAfterTheConfiguredCapAndMalformedMessagesStopImmediately() {
        JsonProcessingException malformed = new JsonMappingException(null, Constants.MALFORMED_OFFLINE_SYNC_MESSAGE);
        assertEquals(PublishFailureClassifier.Kind.PERMANENT, classifier.classify(malformed));
        assertTrue(classifier.failsPermanently(PublishFailureClassifier.Kind.PERMANENT, 1, 8));
        assertFalse(classifier.failsPermanently(PublishFailureClassifier.Kind.NACK, 7, 8));
        assertTrue(classifier.failsPermanently(PublishFailureClassifier.Kind.NACK, 8, 8));
        assertTrue(classifier.failsPermanently(PublishFailureClassifier.Kind.RETURNED, 8, 8));
        assertEquals(PublishFailureClassifier.Kind.PERMANENT,
                classifier.classify(new IllegalStateException(Constants.NO_MESSAGE_BROKER)));
    }

    @Test
    void unconfirmedSendIsTransientSoItKeepsRetrying() {
        assertEquals(PublishFailureClassifier.Kind.TRANSIENT,
                classifier.classify(new IllegalStateException(Constants.PUBLISH_NOT_CONFIRMED)));
        assertFalse(classifier.failsPermanently(PublishFailureClassifier.Kind.TRANSIENT, 50, 8));
    }
}
