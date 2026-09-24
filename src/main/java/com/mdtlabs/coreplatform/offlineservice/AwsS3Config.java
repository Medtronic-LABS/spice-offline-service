package com.mdtlabs.coreplatform.offlineservice;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import com.amazonaws.auth.WebIdentityTokenCredentialsProvider;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * <p>
 * This class is a configuration class to handle the s3 operations.
 * Loaded when {@code OFFLINE_STORAGE_PROVIDER} is {@code s3} or unset (default).
 * Skipped for {@code local} and {@code gcs} so GCP pods do not need AWS credentials.
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Configuration
@ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_S3,
        matchIfMissing = true)
public class AwsS3Config {

    @Value("${cloud.aws.region.static}")
    private String region;

    @Value("${cloud.aws.environment}")
    private String awsEnvironment;

     /**
     * Generates an Amazon S3 client based on the environment.
     * For EKS, it uses WebIdentityTokenCredentialsProvider.
     * For EC2, it uses region from the application properties.
     *
     * @return The Amazon S3 client.
     */
    @Bean
    public AmazonS3 getS3Client() {
        if (Constants.AWS_ENVIRONMENT_EKS.equalsIgnoreCase(awsEnvironment)) {
            return AmazonS3ClientBuilder.standard()
                    .withRegion(region)
                    .withCredentials(WebIdentityTokenCredentialsProvider.create())
                    .build();
        }
        return AmazonS3ClientBuilder.standard()
            .withRegion(region)
            .build();
    }
}
