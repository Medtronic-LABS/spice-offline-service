package com.mdtlabs.coreplatform.offlineservice.common;

import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.OfflineSyncDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.S3FileDTO;

import java.io.ByteArrayInputStream;
import java.util.List;

/**
 * This class used to set testData for unit Testcases
 */
public class TestDataProvider {

    /**
     * Get Household Object For Test Data
     *
     * @return HouseholdDTO Object
     */
    public static HouseholdDTO getHouseholdData() {
        HouseholdDTO householdDTO = new HouseholdDTO();
        householdDTO.setHouseholdNo(TestConstants.ONE);
        householdDTO.setName(TestConstants.NAME);
        householdDTO.setHeadPhoneNumber(TestConstants.PHONE_NUMBER);
        householdDTO.setHouseholdMembers(List.of(getHouseHoldMember()));
        return householdDTO;
    }

    /**
     * Get Household Member for TestData
     *
     * @return HouseholdMember data
     */
    public static HouseholdMemberDTO getHouseHoldMember() {
        HouseholdMemberDTO householdMemberDTO = new HouseholdMemberDTO();
        householdMemberDTO.setGender(TestConstants.GENDER);
        householdMemberDTO.setName(TestConstants.NAME);
        householdMemberDTO.setHouseholdRelationship(TestConstants.NAME);
        householdMemberDTO.setPhoneNumber(TestConstants.PHONE_NUMBER);
        return householdMemberDTO;
    }

    /**
     * Get Offline Sync for TestData
     *
     * @return OfflineSync data
     */
    public static OfflineSyncDTO getOfflineSync() {
        OfflineSyncDTO offlineSyncDTO = new OfflineSyncDTO();
        offlineSyncDTO.setType(Constants.HOUSEHOLD);
        offlineSyncDTO.setFhirId(TestConstants.FHIR_ID);
        offlineSyncDTO.setStatus(Constants.SUCCESS);
        return offlineSyncDTO;
    }

    /**
     * Get S3 File for TestData
     *
     * @return S3File data
     */
    public static S3FileDTO getS3File() {
        S3FileDTO s3FileDTO = new S3FileDTO();
        s3FileDTO.setInputStream(new ByteArrayInputStream(TestConstants.INPUT_BYTES));
        s3FileDTO.setContentLength(TestConstants.TWO);
        return s3FileDTO;
    }
}
