package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

@Data
public class SqsResponseDTO {

    private List<HouseholdDTO> houseHolds;

    private List<HouseholdMemberDTO> householdMembers;
}
