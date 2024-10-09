package com.mdtlabs.coreplatform.offlineservice.producer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.AwsSqsConfig;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;

@Service
public class ProducerService {

    @Autowired(required = false)
    AwsSqsConfig awsSqsConfig;

    @Autowired(required = false)
    private SqsTemplate sqsTemplate;

    @Value("${app.is-aws-sqs-enabled}")
    public Boolean isAwsSqsEnabled;

    @Value("${app.is-rabbitmq-sqs-enabled}")
    public Boolean isRabbitMqSqsEnabled;

    @Value("${app.mq-producer-channnel}")
    public String producerChannel;

    @Autowired
    public StreamBridge streamBridge;


    public void sendMessage(String messageBody, String messageGroupId,
                            Map<String, Object> messageAttributes, String requestQueueURL) {

        if(isAwsSqsEnabled) {
            sqsTemplate.send(sqsSendOptions -> sqsSendOptions.queue(requestQueueURL).payload(messageBody)
                    .messageGroupId(messageGroupId)
                    .headers(messageAttributes));
        }
        if(isRabbitMqSqsEnabled) {
            messageAttributes.put(Constants.FIELD_MESSAGE_GROUP_ID, messageGroupId);
            MessageHeaders messageHeaders = new MessageHeaders(messageAttributes);
            Message<String> message = MessageBuilder
                    .withPayload(messageBody)
                    .copyHeaders(messageHeaders)
                    .build();

            streamBridge.send(producerChannel, List.of(message));
        }
    }

    public void sendBulkMessage(List<Message<String>> messageEntries, String requestQueueURL)
    {

        if(isAwsSqsEnabled)
            sqsTemplate.sendMany(requestQueueURL, messageEntries);
        if(isRabbitMqSqsEnabled)
            streamBridge.send(producerChannel, messageEntries);
    }
}
