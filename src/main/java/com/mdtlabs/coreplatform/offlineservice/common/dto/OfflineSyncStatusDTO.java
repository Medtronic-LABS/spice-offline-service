package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.Date;

@Data
public class OfflineSyncStatusDTO {

    private Long id;
    private String status;
    private Date updatedAt;

}
