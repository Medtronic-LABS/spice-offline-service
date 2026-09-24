package com.mdtlabs.coreplatform.offlineservice.storage;

import com.amazonaws.services.s3.AmazonS3;
import com.google.cloud.storage.Storage;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * Selects the active {@link ObjectStorageService} from {@code app.storage.provider}
 * ({@code s3}, {@code gcs}, or {@code local}), matching spice-service's
 * {@code AnalyticsStorageConfig} pattern.
 */
@Configuration
public class ObjectStorageConfig {

    @Bean
    @ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_S3,
            matchIfMissing = true)
    public ObjectStorageService s3ObjectStorageService(AmazonS3 amazonS3) {
        Logger.logInfo(Constants.OFFLINE_OBJECT_STORAGE_PROVIDER + Constants.STORAGE_PROVIDER_S3);
        return new S3ObjectStorageService(amazonS3);
    }

    @Bean
    @ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_GCS)
    public ObjectStorageService gcsObjectStorageService(Storage storage) {
        Logger.logInfo(Constants.OFFLINE_OBJECT_STORAGE_PROVIDER + Constants.STORAGE_PROVIDER_GCS);
        return new GcsObjectStorageService(storage);
    }

    @Bean
    @ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_LOCAL)
    public ObjectStorageService localObjectStorageService() {
        Logger.logInfo(Constants.OFFLINE_OBJECT_STORAGE_PROVIDER + Constants.STORAGE_PROVIDER_LOCAL);
        return new LocalObjectStorageService();
    }
}
