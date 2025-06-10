package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.Date;
import java.util.List;

/**
 * <p>
 * This is a DTO class for CBS Details.
 * <p>
 *
 * @author Denisha.J Created on Feb 13, 2025.
 */
@Data
public class CBSDTO {

    private List<String> notifiableConditions;

    private String birth;

    private FollowUpDTO followUp;

    private Date dateOfDelivery;

    private String otherNotifiableConditions;

    private Boolean deathOfMother;

}
