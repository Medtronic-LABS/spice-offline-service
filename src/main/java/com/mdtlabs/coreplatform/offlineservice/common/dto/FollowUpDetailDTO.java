package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.mdtlabs.coreplatform.offlineservice.common.enumeration.CallStatus;
import lombok.Data;

import java.util.Date;
import java.util.Objects;

/**
 * <p>
 * This is a DTO class for follow up details information.
 * </p>
 *
 * @author Maria Antony Created on April 29, 2024.
 */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class FollowUpDetailDTO {

    private Long id;

    private Long callRegisterId;

    private Date callDate;

    private CallStatus status;

    private String reason;

    private String otherReason;

    private String otherVisitedFacilityName;

    private String visitedFacilityId;

    private String patientStatus;

    private Long attempts;

    private String latitude;

    private String longitude;

    private boolean isInitiated;

    /** Mobile call-register fields (mapped to spice before sync). */
    @JsonProperty("isWrongNumber")
    private Boolean wrongNumber;

    private String callType;

    private Long followUpId;

    private Boolean isSynced;

    private String calledByUserId;

    private String calledByUserFullName;

    private String calledByUserRole;

    private String visitRejectReason;

    private String otherVisitRejectReason;

    private Boolean isWillingToVisitUHC;

    private Long referenceId;

    private Long createdBy;

    private Long updatedBy;

    private Date createdAt;

    private Date updatedAt;

    @JsonProperty("isActive")
    private boolean isActive;

    @JsonProperty("isDeleted")
    private boolean isDeleted;

    @JsonProperty("duration")
    private Double durationMinutes;

    private Double latitudeValue;

    private Double longitudeValue;

    @JsonSetter("latitude")
    public void setLatitudeFromMobile(Number latitude) {
        if (Objects.isNull(latitude)) {
            return;
        }
        this.latitudeValue = latitude.doubleValue();
        this.latitude = String.valueOf(latitude);
    }

    @JsonSetter("longitude")
    public void setLongitudeFromMobile(Number longitude) {
        if (Objects.isNull(longitude)) {
            return;
        }
        this.longitudeValue = longitude.doubleValue();
        this.longitude = String.valueOf(longitude);
    }

}
