package com.mdtlabs.coreplatform.offlineservice.producer;

import com.mdtlabs.coreplatform.offlineservice.AwsSqsConfig;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

@Service
public class ProducerService {

    @Autowired
    AwsSqsConfig awsSqsConfig;

    @Autowired
    private SqsTemplate sqsTemplate;

    public void sendMessage(String messageBody, String messageGroupId,
                                           Map<String, Object> messageAttributes,
                                           String messageDuplicationId, String requestQueueURL) {
        sqsTemplate.send(sqsSendOptions -> sqsSendOptions.queue(requestQueueURL).payload(messageBody)
                .messageDeduplicationId(messageDuplicationId).messageGroupId(messageGroupId)
                .headers(messageAttributes));
    }

    public void sendBulkMessage(List<Message<String>> messageEntries, String requestQueueURL) {
        sqsTemplate.sendMany(requestQueueURL, messageEntries);
    }
}
