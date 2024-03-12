package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.util.List;

import lombok.Data;

/**
 * <p>
 * This is a DTO class for a household.
 * </p>
 *
 */
@Data
public class HouseholdDTO {

    private String id;
    private String referenceId;
    private Long householdNo;
    private String name;
    private String village;
    private String landmark;
    private String headPhoneNumber;
    private int noOfPeople;
    private boolean ownedHandWashingFacilityWithSoap;
    private boolean ownedTreatedBedNet;
    private Boolean ownedAnImprovedLatrine;
    private Integer bedNetCount;
    private List<HouseholdMemberDTO> householdMembers;
    private String type;
    private String houseHoldUUID;
    private ProvenanceDTO provenance;
    private Double latitude;
    private Double longitude;
}