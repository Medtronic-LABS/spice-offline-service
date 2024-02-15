package com.mdtlabs.coreplatform.offlineservice.helper;

import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.offlineservice.AwsS3Config;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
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
        Logger.logInfo("Upload response file to S3: " + path);
        awsS3Config.getS3Client().putObject(s3Bucket, path, data);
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
