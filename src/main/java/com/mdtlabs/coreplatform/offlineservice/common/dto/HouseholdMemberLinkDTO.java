package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.io.Serializable;

@Data
public class HouseholdMemberLinkDTO implements Serializable {

    private String memberId;

    private String status;

    private Boolean isShow;
}
