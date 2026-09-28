package com.mdtlabs.coreplatform.offlineservice.storage;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.util.Objects;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;

import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;

/**
 * Google Cloud Storage-backed {@link ObjectStorageService}.
 * <p>
 * Bucket name is constructor-injected: field {@code @Value} is not applied to instances
 * created with {@code new} inside {@code @Bean} methods.
 */
public class GcsObjectStorageService implements ObjectStorageService {

    private final String bucketName;
    private final Storage storage;

    public GcsObjectStorageService(Storage storage, String bucketName) {
        this.storage = storage;
        this.bucketName = bucketName;
    }

    @Override
    public void upload(String objectKey, File file) {
        Logger.logInfo(StringUtil.concatString("Upload response file to GCS: ", objectKey,
                " bucket=", Objects.toString(bucketName, "<null>")));
        requireBucket();
        try {
            BlobId blobId = BlobId.of(bucketName, objectKey);
            BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
            storage.createFrom(blobInfo, file.toPath());
        } catch (IOException e) {
            Logger.logError(e);
            throw new SpiceValidation(1008, e.getMessage());
        }
    }

    @Override
    public FileDTO get(String objectKey) {
        Logger.logInfo(StringUtil.concatString("Getting file from GCS: ", objectKey));
        requireBucket();
        Blob blob = storage.get(BlobId.of(bucketName, objectKey));
        if (Objects.isNull(blob) || !blob.exists()) {
            throw new SpiceValidation(1008, StringUtil.concatString("GCS object not found: ", objectKey));
        }
        ReadChannel reader = blob.reader();
        InputStream inputStream = Channels.newInputStream(reader);
        long size = Objects.nonNull(blob.getSize()) ? blob.getSize() : 0L;
        return new FileDTO(inputStream, size, objectKey);
    }

    @Override
    public boolean exists(String objectKey) {
        Logger.logInfo(StringUtil.concatString("Checking if the file exists in GCS: ", objectKey));
        requireBucket();
        Blob blob = storage.get(BlobId.of(bucketName, objectKey));
        return Objects.nonNull(blob) && blob.exists();
    }

    @Override
    public String objectUrl(String objectKey) {
        requireBucket();
        return StringUtil.concatString("https://storage.googleapis.com/", bucketName, "/", objectKey);
    }

    private void requireBucket() {
        if (Objects.isNull(bucketName) || bucketName.isBlank()) {
            Logger.logError(StringUtil.concatString(
                    "Object storage bucket is not configured for ", Constants.STORAGE_PROVIDER_GCS,
                    " (set BUCKET_NAME or S3_BUCKET_NAME)"));
            throw new SpiceValidation(1008, "Object storage bucket is not configured for "
                    + Constants.STORAGE_PROVIDER_GCS);
        }
    }
}
