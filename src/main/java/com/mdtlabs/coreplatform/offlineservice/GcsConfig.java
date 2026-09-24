package com.mdtlabs.coreplatform.offlineservice;

import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * Google Cloud Storage client for pre-sync / sync blobs when
 * {@code OFFLINE_STORAGE_PROVIDER=gcs}. Auth uses Application Default Credentials
 * ({@code GOOGLE_APPLICATION_CREDENTIALS}), matching the GKE mount pattern used by spice-service.
 */
@Configuration
@ConditionalOnProperty(name = "app.storage.provider", havingValue = Constants.STORAGE_PROVIDER_GCS)
public class GcsConfig {

    /**
     * Builds a GCS client from the mounted service-account key / workload identity.
     *
     * @return the Google Cloud Storage client
     */
    @Bean
    public Storage googleCloudStorage() {
        try {
            Storage storage = StorageOptions.getDefaultInstance().getService();
            Logger.logInfo("GCS client initialized using Application Default Credentials");
            return storage;
        } catch (Exception exception) {
            throw new IllegalStateException(
                    "Failed to initialize GCS client using Application Default Credentials",
                    exception);
        }
    }
}
