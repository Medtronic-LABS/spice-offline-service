package com.mdtlabs.coreplatform.offlineservice.helper;

import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.storage.ObjectStorageService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Shared helpers for offline-service. Object upload/get/exists delegate to the active
 * {@link ObjectStorageService} (S3, GCS, or local), selected by {@code app.storage.provider}.
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Service
public class HelperService {

    @Value("${cloud.aws.s3.bucket.consent-form-folder}")
    private String consentFormBucketFolder;

    private final ObjectStorageService objectStorage;

    public HelperService(ObjectStorageService objectStorage) {
        this.objectStorage = objectStorage;
    }

    /**
     * Upload the file into the configured object store.
     *
     * @param path object key
     * @param data content
     */
    public void uploadFileToS3(String path, File data) {
        objectStorage.upload(path, data);
    }

    /**
     * Upload consent form file into the configured object store.
     *
     * @param file signature file
     * @return object URL / URI
     */
    public CompletableFuture<String> uploadConsentFormFileToS3(MultipartFile file) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                File fileObj = convertMultipartFileToFile(file);
                String fileName = StringUtil.concatString(consentFormBucketFolder, file.getOriginalFilename());
                objectStorage.upload(fileName, fileObj);
                String url = objectStorage.objectUrl(fileName);
                Files.delete(fileObj.toPath());
                return url;
            } catch (IOException e) {
                throw new SpiceValidation(1008, e.getMessage());
            }
        });
    }

    private File convertMultipartFileToFile(MultipartFile file) {
        File convertedFile = new File(Objects.requireNonNull(file.getOriginalFilename()));
        try (FileOutputStream fos = new FileOutputStream(convertedFile)) {
            fos.write(file.getBytes());
        } catch (IOException e) {
            Logger.logError(e);
            throw new SpiceValidation(1514, e.getMessage());
        }
        return convertedFile;
    }

    /**
     * Stream the file from the configured object store.
     *
     * @param path object key
     */
    public FileDTO getFileFromS3(String path) {
        return objectStorage.get(path);
    }

    /**
     * Check if the file exists in the configured object store.
     *
     * @param path object key
     */
    public boolean isFileExistInS3(String path) {
        return objectStorage.exists(path);
    }

    /**
     * Get the hash string of the input data.
     *
     * @param data input data
     * @return hash string
     */
    public String getHashString(String data) {
        try {
            MessageDigest messageDigest = MessageDigest.getInstance(Constants.HASH_ALGORITHM_SHA_256);
            byte[] hashBytes = messageDigest.digest(data.getBytes());
            return new BigInteger(Constants.ONE, hashBytes).toString(Constants.SIXTEENTH);
        } catch (NoSuchAlgorithmException e) {
            throw new SpiceValidation();
        }
    }
}
