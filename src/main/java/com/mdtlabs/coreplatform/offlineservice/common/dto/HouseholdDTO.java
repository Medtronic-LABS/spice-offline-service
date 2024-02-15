package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

@Data
public class HouseholdDTO {

    private String id;
    private String name;
    private Long villageId;
    private String landmark;
    private String headPhoneNumber;
    private Integer noOfPeople;
    private Long householdNo;
    private boolean ownedHandWashingFacilityWithSoap;
    private boolean ownedTreatedBedNet;
    private Boolean ownedAnImprovedLatrine;
    private Integer bedNetCount;
    private List<HouseholdMemberDTO> householdMembers;
    private boolean isValidHousehold = true;

}