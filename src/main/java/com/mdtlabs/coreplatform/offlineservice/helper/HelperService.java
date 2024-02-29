package com.mdtlabs.coreplatform.offlineservice.helper;

import com.amazonaws.services.s3.model.S3Object;
import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.AwsS3Config;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.S3FileDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.File;
import java.math.BigInteger;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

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

    @Autowired
    AwsS3Config awsS3Config;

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
     * Stream the file from S3
     *
     * @param path - S3 folder path
     */
    public S3FileDTO getFileFromS3(String path) {
        Logger.logInfo(StringUtil.concatString("Getting file from S3: ", path));
        S3Object s3Object = awsS3Config.getS3Client().getObject(s3Bucket, path);
        return new S3FileDTO(s3Object.getObjectContent(), s3Object.getObjectMetadata().getContentLength());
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
