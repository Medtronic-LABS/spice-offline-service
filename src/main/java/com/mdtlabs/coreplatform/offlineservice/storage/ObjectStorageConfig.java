package com.mdtlabs.coreplatform.offlineservice.storage;

import java.util.Objects;

import com.amazonaws.services.s3.AmazonS3;
import com.google.cloud.storage.Storage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * Selects the active {@link ObjectStorageService} from {@code app.storage.provider}
 * ({@code s3}, {@code gcs}, or {@code local}), matching spice-service's
 * {@code AnalyticsStorageConfig} pattern.
 * <p>
 * Bucket / local path are constructor-injected. Field {@code @Value} on types created with
 * {@code new} inside {@code @Bean} methods is not applied, which left GCS uploads failing
 * with a blank bucket on GCP training even when {@code BUCKET_NAME} was set.
 */
@Configuration
public class ObjectStorageConfig {

    @Bean
    @ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_S3,
            matchIfMissing = true)
    public ObjectStorageService s3ObjectStorageService(AmazonS3 amazonS3,
                                                       @Value("${BUCKET_NAME:}") String bucketName,
                                                       @Value("${S3_BUCKET_NAME:}") String s3BucketName) {
        String resolved = resolveBucketName(bucketName, s3BucketName);
        Logger.logInfo(StringUtil.concatString(Constants.OFFLINE_OBJECT_STORAGE_PROVIDER,
                Constants.STORAGE_PROVIDER_S3, " bucket=", blankToEmptyLabel(resolved)));
        return new S3ObjectStorageService(amazonS3, resolved);
    }

    @Bean
    @ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_GCS)
    public ObjectStorageService gcsObjectStorageService(Storage storage,
                                                       @Value("${BUCKET_NAME:}") String bucketName,
                                                       @Value("${S3_BUCKET_NAME:}") String s3BucketName) {
        String resolved = resolveBucketName(bucketName, s3BucketName);
        Logger.logInfo(StringUtil.concatString(Constants.OFFLINE_OBJECT_STORAGE_PROVIDER,
                Constants.STORAGE_PROVIDER_GCS, " bucket=", blankToEmptyLabel(resolved)));
        return new GcsObjectStorageService(storage, resolved);
    }

    @Bean
    @ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_LOCAL)
    public ObjectStorageService localObjectStorageService(
            @Value("${app.storage.local-base-path:/log/s3-local}") String localBasePath) {
        Logger.logInfo(Constants.OFFLINE_OBJECT_STORAGE_PROVIDER + Constants.STORAGE_PROVIDER_LOCAL);
        return new LocalObjectStorageService(localBasePath);
    }

    /**
     * Prefer {@code BUCKET_NAME} when non-blank; otherwise {@code S3_BUCKET_NAME}.
     * Spring {@code ${BUCKET_NAME:${S3_BUCKET_NAME:}}} does not fall through when
     * {@code BUCKET_NAME} is explicitly set to an empty string (training configmap).
     */
    static String resolveBucketName(String bucketName, String s3BucketName) {
        if (Objects.nonNull(bucketName) && !bucketName.isBlank()) {
            return bucketName.trim();
        }
        if (Objects.nonNull(s3BucketName) && !s3BucketName.isBlank()) {
            return s3BucketName.trim();
        }
        return "";
    }

    private static String blankToEmptyLabel(String value) {
        return Objects.isNull(value) || value.isBlank() ? "<empty>" : value;
    }
}
