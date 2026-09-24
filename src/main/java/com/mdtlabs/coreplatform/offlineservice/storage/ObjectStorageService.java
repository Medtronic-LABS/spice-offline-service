package com.mdtlabs.coreplatform.offlineservice.storage;

import java.io.File;

import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;

/**
 * Object-storage backend for offline-service blobs (pre-sync slices, sync response files, etc.).
 * <p>
 * One implementation is active per process, selected by {@code app.storage.provider}
 * ({@code s3}, {@code gcs}, or {@code local}) — same Strategy pattern spice uses for
 * {@code AnalyticsStorageService}.
 * </p>
 */
public interface ObjectStorageService {

    /**
     * Uploads a local file to the object key.
     *
     * @param objectKey bucket-relative key (or path under the local base directory)
     * @param file      content to store
     */
    void upload(String objectKey, File file);

    /**
     * Opens a stream to the stored object.
     *
     * @param objectKey bucket-relative key
     * @return stream + size + key
     */
    FileDTO get(String objectKey);

    /**
     * @param objectKey bucket-relative key
     * @return true when the object exists
     */
    boolean exists(String objectKey);

    /**
     * Locator for a stored object (HTTPS URL for cloud providers, {@code file:} URI for local).
     *
     * @param objectKey bucket-relative key
     * @return URL or URI string
     */
    String objectUrl(String objectKey);
}
