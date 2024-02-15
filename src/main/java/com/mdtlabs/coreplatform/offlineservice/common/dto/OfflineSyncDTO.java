package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.Date;
import java.util.List;
import java.util.Map;

@Data
public class OfflineSyncDTO {

    private List<Map<String, Object>> houseHolds;

    private String uuId;

    private List<Map<String, Object>> members;

    private Date lastSyncTime;

    private long villageId;

    private long userId;

    private String requestId;
}