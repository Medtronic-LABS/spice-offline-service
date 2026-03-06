package com.mdtlabs.coreplatform.offlineservice.producer;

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

    @Value("${app.is-aws-sqs-enabled}")
    public Boolean isAwsSqsEnabled;

    @Value("${app.is-rabbitmq-sqs-enabled}")
    public Boolean isRabbitMqSqsEnabled;

    @Value("${app.mq-producer-channnel}")
    public String producerChannel;

    private final StreamBridge streamBridge;

    private final SqsTemplate sqsTemplate;

    @Autowired
    public ProducerService(StreamBridge streamBridge, @Autowired(required = false) SqsTemplate sqsTemplate) {
        this.streamBridge = streamBridge;
        this.sqsTemplate = sqsTemplate;
    }

    public void sendMessage(String messageBody, String messageGroupId,
                            Map<String, Object> messageAttributes, String requestQueueURL) {

        if (Boolean.TRUE.equals(isAwsSqsEnabled)) {
            sqsTemplate.send(sqsSendOptions -> sqsSendOptions.queue(requestQueueURL).payload(messageBody)
                    .messageGroupId(messageGroupId)
                    .headers(messageAttributes));
        }
        if (Boolean.TRUE.equals(isRabbitMqSqsEnabled)) {
            messageAttributes.put(Constants.FIELD_MESSAGE_GROUP_ID, messageGroupId);
            MessageHeaders messageHeaders = new MessageHeaders(messageAttributes);
            Message<String> message = MessageBuilder
                    .withPayload(messageBody)
                    .copyHeaders(messageHeaders)
                    .build();

            streamBridge.send(producerChannel, message);
        }
    }

    public void sendBulkMessage(List<Message<String>> messageEntries, String requestQueueURL)
    {

        if (Boolean.TRUE.equals(isAwsSqsEnabled))
            sqsTemplate.sendMany(requestQueueURL, messageEntries);
        if (Boolean.TRUE.equals(isRabbitMqSqsEnabled)) {
            // Send each message individually; the RabbitMQ binder expects one message per send().
            // Sending a List as payload causes MessageHandlingException and does not match consumer expectations.
            // Trade-off: N sends instead of one; batch size is already capped (e.g. 10) upstream.
            for (Message<String> message : messageEntries) {
                streamBridge.send(producerChannel, message);
            }
        }
    }
}
