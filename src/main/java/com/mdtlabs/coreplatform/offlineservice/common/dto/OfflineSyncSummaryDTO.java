package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OfflineSyncSummaryDTO {

    private Integer spiceUserId;
    private String type;
    private String assessmentType;
    private String status;
    private Long count;

}
