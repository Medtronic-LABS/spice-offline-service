package com.mdtlabs.coreplatform.offlineservice.storage;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

import org.springframework.beans.factory.annotation.Value;

import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.logger.Logger;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;

/**
 * Local-filesystem {@link ObjectStorageService} for Docker/dev when S3/GCS is unavailable.
 */
public class LocalObjectStorageService implements ObjectStorageService {

    @Value("${app.storage.local-base-path:/log/s3-local}")
    private String localBasePath;

    @Override
    public void upload(String objectKey, File file) {
        Logger.logInfo(StringUtil.concatString("Upload response file to local storage: ", objectKey));
        try {
            Path target = resolveLocalPath(objectKey);
            Files.createDirectories(target.getParent());
            Files.copy(file.toPath(), target, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            Logger.logError(e);
            throw new SpiceValidation(1008, e.getMessage());
        }
    }

    @Override
    public FileDTO get(String objectKey) {
        Logger.logInfo(StringUtil.concatString("Getting file from local storage: ", objectKey));
        try {
            Path target = resolveLocalPath(objectKey);
            if (!Files.exists(target) || !Files.isRegularFile(target)) {
                throw new SpiceValidation(1008, StringUtil.concatString("Local object not found: ", objectKey));
            }
            InputStream inputStream = Files.newInputStream(target);
            return new FileDTO(inputStream, Files.size(target), objectKey);
        } catch (IOException e) {
            Logger.logError(e);
            throw new SpiceValidation(1008, e.getMessage());
        }
    }

    @Override
    public boolean exists(String objectKey) {
        Logger.logInfo(StringUtil.concatString("Checking if the file exists in local storage: ", objectKey));
        return Files.isRegularFile(resolveLocalPath(objectKey));
    }

    @Override
    public String objectUrl(String objectKey) {
        return resolveLocalPath(objectKey).toUri().toString();
    }

    private Path resolveLocalPath(String path) {
        Path base = Path.of(localBasePath).toAbsolutePath().normalize();
        Path resolved = base.resolve(path).normalize();
        if (!resolved.startsWith(base)) {
            throw new SpiceValidation(1008, "Invalid storage path");
        }
        return resolved;
    }
}
