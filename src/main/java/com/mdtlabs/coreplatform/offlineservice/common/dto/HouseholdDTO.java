package com.mdtlabs.coreplatform.offlineservice.common.dto;

import java.io.Serializable;
import java.util.Date;
import java.util.List;

import lombok.Data;

/**
 * <p>
 * This is a DTO class for a household.
 * </p>
 *
 */
@Data
public class HouseholdDTO implements Serializable {

    private String id;

    private String referenceId;

    private String txnId;

    private String baseEntityId;

    private String householdNo;

    private Integer disabilityPersonsCount;

    private String householdHeadOccupation;

    private String otherOccupation;

    private String name;

    private String village;

    private String villageId;

    private int noOfPeople;

    private List<HouseholdMemberDTO> householdMembers;

    private String type;

    private String version;

    private Date lastUpdated;

    private ProvenanceDTO provenance;

    private Double latitude;

    private Double longitude;

    //to add
    private String subVillageId;

    //to add
    private String subVillage;

    //to add
    private String householdType;

    //to add
    private Double monthlyIncome;

    //to add
    private String monthlyIncomeRange;

    //to add
    private Long shasthyaShebikaId;

    private Long createdAt;

    private Long updatedAt;

    /**
     * UHIS-3826 (WB1-B8, PRD UC-07): the registration form and version this record was captured on; optional (null
     * from older apps). Passed on to spice-service, which checks it.
     */
    private List<FormVersionRefDTO> formVersions;

}