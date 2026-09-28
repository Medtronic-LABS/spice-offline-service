package com.mdtlabs.coreplatform.offlineservice.storage;

import java.io.File;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.S3Object;

import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;

/**
 * AWS S3-backed {@link ObjectStorageService}.
 * <p>
 * Bucket name is constructor-injected: field {@code @Value} is not applied to instances
 * created with {@code new} inside {@code @Bean} methods.
 */
public class S3ObjectStorageService implements ObjectStorageService {

    private final String bucketName;
    private final AmazonS3 s3Client;

    public S3ObjectStorageService(AmazonS3 s3Client, String bucketName) {
        this.s3Client = s3Client;
        this.bucketName = bucketName;
    }

    @Override
    public void upload(String objectKey, File file) {
        Logger.logInfo(StringUtil.concatString("Upload response file to S3: ", objectKey,
                " bucket=", bucketName));
        s3Client.putObject(bucketName, objectKey, file);
    }

    @Override
    public FileDTO get(String objectKey) {
        Logger.logInfo(StringUtil.concatString("Getting file from S3: ", objectKey));
        S3Object s3Object = s3Client.getObject(bucketName, objectKey);
        return new FileDTO(s3Object.getObjectContent(), s3Object.getObjectMetadata().getContentLength(), objectKey);
    }

    @Override
    public boolean exists(String objectKey) {
        Logger.logInfo(StringUtil.concatString("Checking if the file exists in S3: ", objectKey));
        return s3Client.doesObjectExist(bucketName, objectKey);
    }

    @Override
    public String objectUrl(String objectKey) {
        return s3Client.getUrl(bucketName, objectKey).toString();
    }
}
