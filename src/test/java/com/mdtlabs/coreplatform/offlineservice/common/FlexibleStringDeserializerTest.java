package com.mdtlabs.coreplatform.offlineservice.common;

import java.util.Map;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDetailsDTO;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

/**
 * Tests for {@link FlexibleStringDeserializer}.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class FlexibleStringDeserializerTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void assessmentDetails_shouldDeserializeGeneralInformationFromJsonObject() throws Exception {
        String json = "{\"generalInformation\":{\"camp_date\":\"2026-05-03T00:00:00+00:00\",\"camp_type\":\"Combined\"}}";

        AssessmentDetailsDTO dto = objectMapper.readValue(json, AssessmentDetailsDTO.class);

        Assertions.assertNotNull(dto.getGeneralInformation());
        Assertions.assertEquals("2026-05-03T00:00:00+00:00", dto.getGeneralInformation().get("camp_date"));
        Assertions.assertEquals("Combined", dto.getGeneralInformation().get("camp_type"));
    }

    @Test
    void assessmentDetails_shouldDeserializeGeneralInformationFromJsonString() throws Exception {
        String json = "{\"generalInformation\":\"{\\\"camp_date\\\":\\\"2026-05-03T00:00:00+00:00\\\",\\\"camp_type\\\":\\\"Combined\\\"}\"}";

        AssessmentDetailsDTO dto = objectMapper.readValue(json, AssessmentDetailsDTO.class);

        Assertions.assertNotNull(dto.getGeneralInformation());
        Assertions.assertEquals("2026-05-03T00:00:00+00:00", dto.getGeneralInformation().get("camp_date"));
        Assertions.assertEquals("Combined", dto.getGeneralInformation().get("camp_type"));
    }

    @Test
    void assessmentDetails_shouldSetGeneralInformationEmptyMapWhenBlankString() throws Exception {
        String json = "{\"generalInformation\":\"   \"}";

        AssessmentDetailsDTO dto = objectMapper.readValue(json, AssessmentDetailsDTO.class);

        Assertions.assertNotNull(dto.getGeneralInformation());
        Assertions.assertTrue(dto.getGeneralInformation().isEmpty());
    }

    @Test
    void deserializer_shouldReturnNullWhenNodeIsNull() throws Exception {
        String json = "{\"generalInformation\":null}";

        AssessmentDetailsDTO dto = objectMapper.readValue(json, AssessmentDetailsDTO.class);

        Assertions.assertNull(dto.getGeneralInformation());
    }

    @Test
    void deserializer_shouldSupportNonStringPrimitiveValuesInsideMap() throws Exception {
        String json = "{\"generalInformation\":{\"camp_type\":\"Combined\",\"camp_count\":2,\"active\":true}}";

        AssessmentDetailsDTO dto = objectMapper.readValue(json, AssessmentDetailsDTO.class);
        Map<String, Object> generalInformation = dto.getGeneralInformation();

        Assertions.assertNotNull(generalInformation);
        Assertions.assertEquals("Combined", generalInformation.get("camp_type"));
        Assertions.assertEquals(2, ((Number) generalInformation.get("camp_count")).intValue());
        Assertions.assertEquals(Boolean.TRUE, generalInformation.get("active"));
    }
}
