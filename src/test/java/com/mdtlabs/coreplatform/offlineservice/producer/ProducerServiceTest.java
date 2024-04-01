package com.mdtlabs.coreplatform.offlineservice.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.TestDataProvider;
import io.awspring.cloud.sqs.operations.SendResult;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * <p>
 * This class has the test methods for Producer Service class.
 * </p>
 *
 * @author Praveen created on Mar 29, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class ProducerServiceTest {

    @InjectMocks
    ProducerService producerService;

    @Mock
    private SqsTemplate sqsTemplate;

    @Test
    void sendMessage() throws JsonProcessingException {
        //given
        Map<String, Object> messageAttributes = new HashMap<>();
        String serializedData = TestDataProvider.serializeData(new HashMap<>());

        //when
        when(sqsTemplate.send(any())).thenReturn(mock(SendResult.class));

        //then
        producerService.sendMessage(serializedData, TestConstants.GROUP_ID,
                messageAttributes, TestConstants.DEDUPLICATION_ID, TestConstants.QUEUE_URL);
        verify(sqsTemplate, atLeastOnce()).send(any());
    }

    @Test
    void sendBulkMessage() throws JsonProcessingException {
        //given
        String serializedData = TestDataProvider.serializeData(new HashMap<>());
        Message<String> message = MessageBuilder
                .withPayload(serializedData)
                .copyHeaders(TestDataProvider.getMessageHeader(TestConstants.ONE, new ArrayList<>()))
                .build();
        List<Message<String>> messageEntries = List.of(message);

        //then
        producerService.sendBulkMessage(messageEntries, TestConstants.QUEUE_URL);
        verify(sqsTemplate, atLeastOnce()).sendMany(TestConstants.QUEUE_URL, messageEntries);
    }
}
