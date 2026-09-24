package com.mdtlabs.coreplatform.offlineservice;

import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests for {@link GcsConfig} ADC client bootstrap.
 */
class GcsConfigTest {

    private final GcsConfig gcsConfig = new GcsConfig();

    @Test
    void googleCloudStorage_returnsDefaultInstanceService() {
        Storage storage = Mockito.mock(Storage.class);
        StorageOptions storageOptions = Mockito.mock(StorageOptions.class);

        try (MockedStatic<StorageOptions> storageOptionsMock = Mockito.mockStatic(StorageOptions.class)) {
            storageOptionsMock.when(StorageOptions::getDefaultInstance).thenReturn(storageOptions);
            Mockito.when(storageOptions.getService()).thenReturn(storage);

            Storage result = gcsConfig.googleCloudStorage();

            Assertions.assertSame(storage, result);
            storageOptionsMock.verify(StorageOptions::getDefaultInstance);
        }
    }

    @Test
    void googleCloudStorage_wrapsInitFailure() {
        StorageOptions storageOptions = Mockito.mock(StorageOptions.class);

        try (MockedStatic<StorageOptions> storageOptionsMock = Mockito.mockStatic(StorageOptions.class)) {
            storageOptionsMock.when(StorageOptions::getDefaultInstance).thenReturn(storageOptions);
            RuntimeException cause = new RuntimeException("Unable to create GCS client");
            Mockito.when(storageOptions.getService()).thenThrow(cause);

            IllegalStateException thrown = assertThrows(IllegalStateException.class,
                    gcsConfig::googleCloudStorage);

            Assertions.assertEquals(
                    "Failed to initialize GCS client using Application Default Credentials",
                    thrown.getMessage());
            Assertions.assertSame(cause, thrown.getCause());
        }
    }
}
