package com.mdtlabs.coreplatform.offlineservice;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;

/**
 * <p>
 * This class is a configuration class to handle the s3 operations.
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Configuration
public class AwsS3Config {
    @Value("${cloud.aws.credentials.access-key}")
    private String awsAccessKeyId;

    @Value("${cloud.aws.credentials.secret-key}")
    private String awsSecretKeyId;

    @Value("${cloud.aws.region.static}")
    private String awsRegion;

    @Bean
    public AmazonS3 getS3Client() {
        BasicAWSCredentials awsCredentials = new BasicAWSCredentials(awsAccessKeyId, awsSecretKeyId);
        return AmazonS3ClientBuilder.standard().withRegion(awsRegion).withCredentials(
                new AWSStaticCredentialsProvider(awsCredentials))
                .build();
    }
}
