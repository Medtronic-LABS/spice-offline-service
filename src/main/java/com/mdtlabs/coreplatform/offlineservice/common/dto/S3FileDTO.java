package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.io.InputStream;

/**
 * <p>
 * This is a DTO class for a S3 file.
 * </p>
 *
 */
@Data
public class S3FileDTO {

    private InputStream inputStream;

    private long contentLength;

    public S3FileDTO() {

    }

    public S3FileDTO(InputStream inputStream, long contentLength) {
        this.inputStream = inputStream;
        this.contentLength = contentLength;
    }
}