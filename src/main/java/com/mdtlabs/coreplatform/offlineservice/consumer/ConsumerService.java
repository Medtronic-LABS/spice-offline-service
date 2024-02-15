package com.mdtlabs.coreplatform.offlineservice.consumer;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.offlineSync.service.OfflineSyncService;
import io.awspring.cloud.sqs.annotation.SqsListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.handler.annotation.Headers;
import org.springframework.stereotype.Service;

/**
 * <p>
 * This class is a service class to perform operation on listen queue
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Service
public class ConsumerService {
    @Autowired
    OfflineSyncService offlineSyncService;

    /**
     * Load request queue based on the name of the request queue.
     * 
     * @param message - Content of the message
     * @param headers - Request headers
     */
    @SqsListener(value = "${cloud.aws.sqs.name.requestQueue}")
    public void loadMessagesFromRequestQueue(String message, @Headers MessageHeaders headers) {
        Logger.logInfo("Listening request queue name : " + "${cloud.aws.sqs.name.requestQueue}");
        offlineSyncService.processRequestQueue(message, headers);
    }

    /**
     * Load response queue based on the name of the request queue.
     *
     * @param message - Content of the message
     * @param headers - Request headers
     */
    @SqsListener(value = "${cloud.aws.sqs.name.responseQueue}")
    public void loadMessagesFromResponseQueue(String message, @Headers MessageHeaders headers) {
        Logger.logInfo("Listening response queue name : " + "${cloud.aws.sqs.name.responseQueue}");
        offlineSyncService.processResponseQueue(message, headers);
    }
}
