package com.mdtlabs.coreplatform.offlineservice.helper;

import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
import com.mdtlabs.coreplatform.offlineservice.storage.ObjectStorageService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.multipart.MultipartFile;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link HelperService} — storage calls delegate to {@link ObjectStorageService}.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class HelperServiceTest {

    @InjectMocks
    HelperService helperService;

    @Mock
    ObjectStorageService objectStorage;

    @Mock
    MultipartFile multipartFile;

    @Test
    void uploadFileToS3_delegatesToObjectStorage() {
        String fileName = StringUtil.concatString(TestConstants.REQUEST_ID, Constants.FILE_EXTENSION_JSON);
        File file = new File(fileName);

        helperService.uploadFileToS3(fileName, file);

        verify(objectStorage).upload(fileName, file);
    }

    @Test
    void getFileFromS3_delegatesToObjectStorage() {
        String fileName = StringUtil.concatString(TestConstants.REQUEST_ID, Constants.FILE_EXTENSION_JSON);
        FileDTO expected = new FileDTO(new ByteArrayInputStream(new byte[]{1}), 1L, fileName);
        when(objectStorage.get(fileName)).thenReturn(expected);

        FileDTO responseFile = helperService.getFileFromS3(fileName);

        Assertions.assertSame(expected, responseFile);
        verify(objectStorage).get(fileName);
    }

    @Test
    void isFileExistInS3_delegatesToObjectStorage() {
        String fileName = StringUtil.concatString(TestConstants.REQUEST_ID, Constants.FILE_EXTENSION_JSON);
        when(objectStorage.exists(fileName)).thenReturn(true);

        assertTrue(helperService.isFileExistInS3(fileName));
        verify(objectStorage).exists(fileName);
    }

    @Test
    void getHashString() {
        String response = helperService.getHashString(TestConstants.ENCRYPTED_PASSWORD);
        Assertions.assertNotNull(response);
    }

    @Test
    void getHashStringWithException() throws NoSuchAlgorithmException {
        MockedStatic<MessageDigest> messageDigest = mockStatic(MessageDigest.class);
        when(MessageDigest.getInstance(Constants.HASH_ALGORITHM_SHA_256)).thenThrow(NoSuchAlgorithmException.class);

        assertThrows(SpiceValidation.class, () -> helperService.getHashString(TestConstants.ENCRYPTED_PASSWORD));
        messageDigest.close();
    }

    @Test
    void uploadConsentFormFileToS3(@org.junit.jupiter.api.io.TempDir Path tempDir) throws IOException {
        ReflectionTestUtils.setField(helperService, "consentFormBucketFolder", TestConstants.CONSENT_FORM_FOLDER);
        Path source = tempDir.resolve(TestConstants.TEST_PDF);
        Files.writeString(source, "sig");
        when(multipartFile.getOriginalFilename()).thenReturn(TestConstants.TEST_PDF);
        when(multipartFile.getBytes()).thenReturn(Files.readAllBytes(source));
        when(objectStorage.objectUrl(anyString())).thenReturn("https://example/consent.pdf");

        CompletableFuture<String> url = helperService.uploadConsentFormFileToS3(multipartFile);

        assertNotNull(url.join());
        verify(objectStorage).upload(eq(TestConstants.CONSENT_FORM_FOLDER + TestConstants.TEST_PDF), any(File.class));
        verify(objectStorage).objectUrl(TestConstants.CONSENT_FORM_FOLDER + TestConstants.TEST_PDF);
    }
}
