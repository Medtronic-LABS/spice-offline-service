package com.mdtlabs.coreplatform.offlineservice.common.dto;

import com.mdtlabs.coreplatform.offlineservice.common.enumeration.UnsuccessfulCallReason;
import com.mdtlabs.coreplatform.offlineservice.common.enumeration.CallStatus;
import lombok.Data;

import java.util.Date;

/**
 * <p>
 * This is a DTO class for follow up details information.
 * </p>
 *
 * @author Maria Antony Created on April 29, 2024.
 */
@Data
public class FollowUpDetailDTO {

    private Date callDate;

    private Long calledAt;

    private Integer duration;

    private CallStatus status;

    private UnsuccessfulCallReason reason;

    private String patientStatus;

    private Long attempts;

    private String latitude;

    private String longitude;

}
