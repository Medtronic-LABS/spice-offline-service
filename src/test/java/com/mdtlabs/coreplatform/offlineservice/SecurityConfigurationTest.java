package com.mdtlabs.coreplatform.offlineservice;

import io.swagger.v3.oas.models.OpenAPI;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.web.cors.CorsConfigurationSource;

/**
 * <p>
 * This class has the test methods for Security configuration class.
 * </p>
 *
 * @author Praveen created on Mar 29, 2024
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class SecurityConfigurationTest {

    @InjectMocks
    SecurityConfiguration securityConfiguration;

    @Test
    void corsConfigurationSource() {
        //then
        CorsConfigurationSource corsConfigurationSource = securityConfiguration.corsConfigurationSource();
        Assertions.assertNotNull(corsConfigurationSource);
    }

    @Test
    void customOpenAPI() {
        //then
        OpenAPI openAPI = securityConfiguration.customOpenAPI();
        Assertions.assertNotNull(openAPI);
    }
}
