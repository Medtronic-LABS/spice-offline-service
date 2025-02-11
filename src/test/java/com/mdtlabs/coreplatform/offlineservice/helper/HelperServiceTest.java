package com.mdtlabs.coreplatform.offlineservice.helper;

import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.S3Object;
import com.mdtlabs.coreplatform.commonservice.common.exception.SpiceValidation;
import com.mdtlabs.coreplatform.commonservice.common.util.StringUtil;
import com.mdtlabs.coreplatform.offlineservice.AwsS3Config;
import com.mdtlabs.coreplatform.offlineservice.common.Constants;
import com.mdtlabs.coreplatform.offlineservice.common.TestConstants;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FileDTO;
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

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * <p>
 * HelperServiceTest class used to test all possible positive
 * and negative cases for all methods and conditions used in HelperServiceTest class.
 * </p>
 *
 * @author Praveen created on Mar 29, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class HelperServiceTest {

    @InjectMocks
    HelperService helperService;

    @Mock
    AwsS3Config awsS3Config;

    @Mock
    MultipartFile multipartFile;

    @Mock
    AmazonS3 amazonS3;

    private static MockedStatic<StringUtil> stringUtil;

    @Test
    void uploadFileToS3() {
        //given
        String fileName = StringUtil.concatString(TestConstants.REQUEST_ID, Constants.FILE_EXTENSION_JSON);
        File file = new File(fileName);
        ReflectionTestUtils.setField(helperService, TestConstants.S3_BUCKET_KEY, TestConstants.S3_BUCKET);
        AmazonS3 s3Client = mock(AmazonS3.class);

        //when
        when(awsS3Config.getS3Client()).thenReturn(s3Client);

        //then
        helperService.uploadFileToS3(fileName, file);
        verify(awsS3Config, atLeastOnce()).getS3Client();
    }

    @Test
    void getFileFromS3() {
        //given
        String fileName = StringUtil.concatString(TestConstants.REQUEST_ID, Constants.FILE_EXTENSION_JSON);
        ReflectionTestUtils.setField(helperService, TestConstants.S3_BUCKET_KEY, TestConstants.S3_BUCKET);
        AmazonS3 s3Client = mock(AmazonS3.class);
        S3Object s3Object = new S3Object();
        ObjectMetadata objectMetadata = new ObjectMetadata();
        objectMetadata.setContentLength(TestConstants.THREE);
        s3Object.setObjectMetadata(new ObjectMetadata());

        //when
        when(awsS3Config.getS3Client()).thenReturn(s3Client);
        when(s3Client.getObject(anyString(), anyString())).thenReturn(s3Object);

        //then
        FileDTO responseFile = helperService.getFileFromS3(fileName);
        Assertions.assertNotNull(responseFile);
    }

    @Test
    void isFileExistInS3() {
        //given
        String fileName = StringUtil.concatString(TestConstants.REQUEST_ID, Constants.FILE_EXTENSION_JSON);
        ReflectionTestUtils.setField(helperService, TestConstants.S3_BUCKET_KEY, TestConstants.S3_BUCKET);
        AmazonS3 s3Client = mock(AmazonS3.class);

        //when
        when(awsS3Config.getS3Client()).thenReturn(s3Client);
        when(s3Client.doesObjectExist(anyString(), anyString())).thenReturn(Boolean.TRUE);

        //then
        boolean response = helperService.isFileExistInS3(fileName);
        Assertions.assertTrue(response);
    }

    @Test
    void getHashString() {
        //given
        String data = TestConstants.ENCRYPTED_PASSWORD;

        //then
        String response = helperService.getHashString(data);
        Assertions.assertNotNull(response);
    }

    @Test
    void getHashStringWithException() throws NoSuchAlgorithmException {
        //given
        String data = TestConstants.ENCRYPTED_PASSWORD;
        MockedStatic<MessageDigest> messageDigest = mockStatic(MessageDigest.class);

        //when
        when(MessageDigest.getInstance(Constants.HASH_ALGORITHM_SHA_256)).thenThrow(NoSuchAlgorithmException.class);

        //then
        assertThrows(SpiceValidation.class, () -> helperService.getHashString(data));
        messageDigest.close();
    }

    @Test
    void uploadConsentFormFileToS3() throws IOException, URISyntaxException {
        //given
        ReflectionTestUtils.setField(helperService, "consentFormBucketFolder", TestConstants.CONSENT_FORM_FOLDER);
        byte[] fileContent = "".getBytes();
        URI uri = new URI(TestConstants.URL + TestConstants.CONSENT_FORM_FOLDER + TestConstants.TEST_PDF);
        URL s3Url = uri.toURL();
        stringUtil = mockStatic(StringUtil.class);

        //when
        when(multipartFile.getOriginalFilename()).thenReturn(TestConstants.TEST_PDF);
        when(multipartFile.getBytes()).thenReturn(fileContent);
        stringUtil.when(StringUtil :: concatString).thenReturn(null + TestConstants.TEST_PDF);

        when(awsS3Config.getS3Client()).thenReturn(amazonS3);
        when(amazonS3.getUrl(any(), any())).thenReturn(s3Url);

        //then
        CompletableFuture<String> url = helperService.uploadConsentFormFileToS3(multipartFile);
        assertNotNull(url);
        Assertions.assertNotNull(helperService.uploadConsentFormFileToS3(multipartFile));
        stringUtil.close();
    }

    @Test
    void uploadConsentFormFileToS3WithException() throws IOException {
        //given
        byte[] fileContent = "".getBytes();
        stringUtil = mockStatic(StringUtil.class);

        //when
        when(multipartFile.getOriginalFilename()).thenReturn(TestConstants.TEST_PDF);
        when(multipartFile.getBytes()).thenReturn(fileContent);
        stringUtil.when(StringUtil :: concatString).thenReturn(null + TestConstants.TEST_PDF);
        when(awsS3Config.getS3Client()).thenReturn(null);

        CompletableFuture<String> response = helperService.uploadConsentFormFileToS3(multipartFile);
        //then
        assertThrows(RuntimeException.class,
                response::join);

        stringUtil.close();
    }

}
