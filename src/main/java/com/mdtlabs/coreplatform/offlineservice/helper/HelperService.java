package com.mdtlabs.coreplatform.offlineservice.helper;

import com.amazonaws.services.s3.model.S3Object;
import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.AwsS3Config;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import org.springframework.beans.factory.annotation.Autowired;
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
 * <p>
 * This class is a service class to perform common operations
 * </p>
 *
 * @author Gopinath created on Feb 14, 2024
 */
@Service
public class HelperService {

    @Value("${cloud.aws.s3.bucket.name}")
    private String s3Bucket;

    @Value("${cloud.aws.s3.bucket.consent-form-folder}")
    private String consentFormBucketFolder;

    AwsS3Config awsS3Config;

    public HelperService(AwsS3Config awsS3Config){
        this.awsS3Config = awsS3Config;
    }

    /**
     * Upload the file into s3
     *
     * @param path - S3 folder path
     * @param data - Content of the file
     */
    public void uploadFileToS3(String path, File data) {
        Logger.logInfo(StringUtil.concatString("Upload response file to S3: ", path));
        awsS3Config.getS3Client().putObject(s3Bucket, path, data);
    }

    /**
     * Upload consent form file into s3
     *
     * @param file - Signature file
     * @return path
     */
    public CompletableFuture<String> uploadConsentFormFileToS3(MultipartFile file) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                File fileObj = convertMultipartFileToFile(file);
                String fileName = StringUtil.concatString(consentFormBucketFolder, file.getOriginalFilename());
                awsS3Config.getS3Client().putObject(s3Bucket, fileName, fileObj);
                String url = awsS3Config.getS3Client().getUrl(s3Bucket, fileName).toString();
                Files.delete(fileObj.toPath());
                return url;
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * To convert the multipart file to file object.
     *
     * @param file - multipart file
     * @return File
     */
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
     * Stream the file from S3
     *
     * @param path - S3 folder path
     */
    public FileDTO getFileFromS3(String path) {
        Logger.logInfo(StringUtil.concatString("Getting file from S3: ", path));
        S3Object s3Object = awsS3Config.getS3Client().getObject(s3Bucket, path);
        return new FileDTO(s3Object.getObjectContent(), s3Object.getObjectMetadata().getContentLength(), path);
    }

    /**
     * Check if the file exists in S3
     *
     * @param path - S3 folder path
     */
    public boolean isFileExistInS3(String path) {
        Logger.logInfo(StringUtil.concatString("Checking if the file exists in S3: ", path));
        return awsS3Config.getS3Client().doesObjectExist(s3Bucket, path);
    }

    /**
     * Get the hash string of the input data
     *
     * @param data - Input data
     * @return - Hash string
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
