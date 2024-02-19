package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.Date;
import java.util.List;
import java.util.Map;

@Data
public class OfflineSyncDTO {

    private List<HouseholdDTO> houseHolds;

    private String uuId;

    private List<HouseholdMemberDTO> members;

    private Date lastSyncTime;

    private long villageId;

    private long userId;

    private String requestId;
}