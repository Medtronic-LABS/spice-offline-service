package com.mdtlabs.coreplatform.offlineservice;

import io.awspring.cloud.sqs.config.SqsMessageListenerContainerFactory;
import io.awspring.cloud.sqs.listener.acknowledgement.handler.AcknowledgementMode;
import io.awspring.cloud.sqs.operations.SqsTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * <p>
 * This class is a configuration class to handle the sqs operations.
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Configuration
public class AwsSqsConfig {

    @Value("${cloud.aws.credentials.access-key}")
    private String awsAccessKeyId;
    @Value("${cloud.aws.credentials.secret-key}")
    private String awsSecretKeyId;

    @Value("${cloud.aws.region.static}")
    private String awsRegion;

    @Bean
    SqsAsyncClient sqsAsyncClient(){
        return SqsAsyncClient
                .builder()
                .region(Region.of(awsRegion)).credentialsProvider(() -> new AwsCredentials() {
            @Override
            public String accessKeyId() {
                return awsAccessKeyId;
            }
            @Override
            public String secretAccessKey() {
                return awsSecretKeyId;
            }
        }).build();
    }

    @Bean
    public SqsTemplate sqsTemplate(SqsAsyncClient sqsAsyncClient){
        return SqsTemplate.builder().sqsAsyncClient(sqsAsyncClient).build();
    }

    @Bean
    SqsMessageListenerContainerFactory<Object> defaultSqsListenerContainerFactory(
            SqsAsyncClient sqsAsyncClient) {
        Logger.logInfo("Sqs queue listener container factory enabled.");
        return SqsMessageListenerContainerFactory.builder()
                .configure(options -> options.maxConcurrentMessages(Constants.TEN))
                .configure(options -> options.acknowledgementMode(AcknowledgementMode.ALWAYS))
                .sqsAsyncClient(sqsAsyncClient).build();
    }
}
