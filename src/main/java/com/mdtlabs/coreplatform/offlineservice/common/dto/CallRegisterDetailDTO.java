package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.io.Serializable;
import java.util.Date;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class CallRegisterDetailDTO implements Serializable {

    private Long callRegisterId;

    private String status;

    private Date callDate;

    private Double duration;

    private String reason;

    private String otherReason;

    private String patientStatus;

    private String latitude;

    private String longitude;

    private String visitedFacilityId;

    private String otherVisitedFacilityName;

    /**
     * Keep Feign/mobile JSON as {@code wrongNumber}; also accept {@code isWrongNumber}.
     */
    @JsonProperty("wrongNumber")
    @JsonAlias("isWrongNumber")
    private boolean wrongNumber;

    private String notes;

    private String callType;

    private Long followUpId;

    private Boolean isSynced;

    private Boolean isWillingToVisitUHC;

    private Long referenceId;

    private Long spiceUserId;
}
