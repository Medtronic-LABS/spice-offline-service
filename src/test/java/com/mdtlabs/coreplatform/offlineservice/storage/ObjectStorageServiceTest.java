package com.mdtlabs.coreplatform.offlineservice.storage;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.S3Object;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ObjectStorageServiceTest {

    @Mock
    AmazonS3 amazonS3;

    @Mock
    Storage gcsStorage;

    @Test
    void s3UploadGetExists() {
        S3ObjectStorageService service = new S3ObjectStorageService(amazonS3, TestConstants.S3_BUCKET);
        File file = new File("x.json");
        S3Object s3Object = new S3Object();
        ObjectMetadata metadata = new ObjectMetadata();
        metadata.setContentLength(3);
        s3Object.setObjectMetadata(metadata);
        when(amazonS3.getObject(TestConstants.S3_BUCKET, "k")).thenReturn(s3Object);
        when(amazonS3.doesObjectExist(TestConstants.S3_BUCKET, "k")).thenReturn(true);

        service.upload("k", file);
        verify(amazonS3).putObject(TestConstants.S3_BUCKET, "k", file);
        Assertions.assertNotNull(service.get("k"));
        assertTrue(service.exists("k"));
    }

    @Test
    void gcsUploadGetExists(@TempDir Path tempDir) throws IOException {
        GcsObjectStorageService service = new GcsObjectStorageService(gcsStorage, TestConstants.S3_BUCKET);
        Path source = tempDir.resolve("source.json.gz");
        Files.writeString(source, "{\"ok\":true}");
        Blob blob = mock(Blob.class);
        ReadChannel reader = mock(ReadChannel.class);
        when(blob.exists()).thenReturn(true);
        when(blob.getSize()).thenReturn(Files.size(source));
        when(blob.reader()).thenReturn(reader);
        when(gcsStorage.get(any(BlobId.class))).thenReturn(blob);

        service.upload("pre-sync/u.json.gz", source.toFile());
        ArgumentCaptor<BlobInfo> captor = ArgumentCaptor.forClass(BlobInfo.class);
        verify(gcsStorage).createFrom(captor.capture(), any(Path.class));
        Assertions.assertEquals("pre-sync/u.json.gz", captor.getValue().getBlobId().getName());

        FileDTO loaded = service.get("pre-sync/u.json.gz");
        Assertions.assertNotNull(loaded.getInputStream());
        assertTrue(service.exists("pre-sync/u.json.gz"));
    }

    @Test
    void gcsMissingObject() {
        GcsObjectStorageService service = new GcsObjectStorageService(gcsStorage, TestConstants.S3_BUCKET);
        when(gcsStorage.get(any(BlobId.class))).thenReturn(null);

        assertThrows(SpiceValidation.class, () -> service.get("missing.json.gz"));
    }

    @Test
    void gcsBlankBucketFailsFast() {
        GcsObjectStorageService service = new GcsObjectStorageService(gcsStorage, "");
        File file = new File("x.json");
        assertThrows(SpiceValidation.class, () -> service.upload("k", file));
    }

    @Test
    void resolveBucketNamePrefersNonBlankBucketName() {
        Assertions.assertEquals("gcs-bucket",
                ObjectStorageConfig.resolveBucketName("gcs-bucket", "s3-bucket"));
        Assertions.assertEquals("s3-bucket",
                ObjectStorageConfig.resolveBucketName("", "s3-bucket"));
        Assertions.assertEquals("s3-bucket",
                ObjectStorageConfig.resolveBucketName("  ", "s3-bucket"));
        Assertions.assertEquals("",
                ObjectStorageConfig.resolveBucketName("", ""));
    }

    @Test
    void localUploadGetExistsRejectsTraversal(@TempDir Path tempDir) throws IOException {
        LocalObjectStorageService service = new LocalObjectStorageService(tempDir.toString());
        Path source = tempDir.resolve("source.json.gz");
        Files.writeString(source, "{\"ok\":true}");
        String key = "pre-sync/user.json.gz";

        service.upload(key, source.toFile());
        assertTrue(service.exists(key));
        FileDTO loaded = service.get(key);
        Assertions.assertEquals(Files.size(tempDir.resolve(key)), loaded.getContentLength());
        loaded.getInputStream().close();

        File traversalTarget = tempDir.resolve("x").toFile();
        assertThrows(SpiceValidation.class, () -> service.upload("../outside.json", traversalTarget));
        assertThrows(SpiceValidation.class, () -> service.get("missing.json.gz"));
    }
}
