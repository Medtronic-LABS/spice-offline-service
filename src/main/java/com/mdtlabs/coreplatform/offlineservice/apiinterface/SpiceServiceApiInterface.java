package com.mdtlabs.coreplatform.offlineservice.apiinterface;

import java.util.List;

import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientDetailsDTO;
import feign.FeignException;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import com.mdtlabs.coreplatform.offlineservice.FeignConfig;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.CallRegisterDetailDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpCriteria;
import com.mdtlabs.coreplatform.offlineservice.common.dto.FollowUpDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.HouseholdMemberDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PatientRequestDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.AssessmentHistoryItemDTO;
import com.mdtlabs.coreplatform.offlineservice.common.dto.PregnancyInfo;
import com.mdtlabs.coreplatform.offlineservice.common.dto.RequestDTO;

/**
 * This API interface used to interact with FHIR mapper
 *
 * @author Nandhakumar
 */
@FeignClient(name = "spice-service", url = "${app.spice-service}", configuration = FeignConfig.class)
public interface SpiceServiceApiInterface {

    /**
     * Create new Household in FHIR DB
     * @param token  auth token
     * @param client auth client
     * @param householdDTO Request DTO
     * @return Household Object
     * @throws FeignException
     */
    @PostMapping("/household/create")
    public ResponseEntity<HouseholdDTO> createHouseHold(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody HouseholdDTO householdDTO) throws FeignException;

    /**
     * Create new Household Member in FHIR DB
     * @param token  auth token
     * @param client auth client
     * @param householdMemberDTO Request DTO
     * @return HouseholdMemberDTO Object
     * @throws FeignException
     */
    @PostMapping("/household/create-member")
    public ResponseEntity<HouseholdMemberDTO> createHouseHoldMember(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody HouseholdMemberDTO householdMemberDTO) throws FeignException;

    /**
     * Update  Household in FHIR DB
     * @param token  auth token
     * @param client auth client
     * @param householdDTO Request DTO
     * @return HouseholdDTO Object
     * @throws FeignException
     */
    @PostMapping("/household/update")
    public ResponseEntity<HouseholdDTO> updateHouseHold(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody HouseholdDTO householdDTO) throws FeignException;

    /**
     * Update  Household Member in FHIR DB
     * @param token  auth token
     * @param client auth client
     * @param householdMemberDTO Request DTO
     * @return HouseholdMemberDTO Object
     * @throws FeignException
     */
    @PostMapping("/household/update-member")
    public ResponseEntity<HouseholdMemberDTO> updateHouseHoldMember(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody HouseholdMemberDTO householdMemberDTO) throws FeignException;

    /**
     * Create assessment in FHIR DB
     * @param token  auth token
     * @param client auth client
     * @param assessmentDTO Assessment DTO
     * @return Assessment Object
     * @throws FeignException
     */
    @PostMapping("/assessment/create")
    public ResponseEntity<AssessmentDTO> createAssessment(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody AssessmentDTO assessmentDTO) throws FeignException;

    /**
     * Creates a Patient resource in a FHIR Bundle by using patient id.
     *
     * @param token   auth token
     * @param client  auth client
     * @param request Request DTO
     * @return The ID of the created Patient resource.
     * @throws FeignException
     */
    @PostMapping("/patient/create")
    public ResponseEntity<String> createPatientByPatientId(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody RequestDTO request) throws FeignException;

    /**
     * update a Patient as deceased and close referral ticket and followup.
     *
     * @param token   auth token
     * @param client  auth client
     * @param householdMemberDTO Request DTO
     * @throws FeignException
     */
    @PostMapping("/patient/update-deceased")
    public ResponseEntity<String> updatePatientDeceased(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody HouseholdMemberDTO householdMemberDTO) throws FeignException;

    /**
     * Retrieve household list
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return Household List
     * @throws FeignException
     */
    @PostMapping("/household/list")
    public List<HouseholdDTO> getHouseholdList(@RequestHeader("Authorization") String token,
                                               @RequestHeader("client") String client,
                                               @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * V2 variant of {@link #getHouseholdList}: fhir-mapper walks every FHIR page internally and
     * returns the complete result in one response, instead of spice-service looping one
     * cross-service call per page. Used by both {@code OfflineSyncServiceImpl.fetchSyncedHouseholds}
     * and {@code fetchSyncedData} - the latter switched from {@link #getHouseholdList} because the
     * per-page loop let a single slow/contended HAPI search compound across every page, exceeding
     * the downstream fan-out's retry budget under load (UHIS-2039).
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return Household List
     * @throws FeignException
     */
    @PostMapping("/household/list/v2")
    public List<HouseholdDTO> getHouseholdListV2(@RequestHeader("Authorization") String token,
                                               @RequestHeader("client") String client,
                                               @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * Retrieve household member list
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return Household member List
     * @throws FeignException
     */
    @PostMapping("/household/member/list")
    public List<HouseholdMemberDTO> getHouseholdMemberList(@RequestHeader("Authorization") String token,
                                                           @RequestHeader("client") String client,
                                                           @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * V2 variant of {@link #getHouseholdMemberList}: fhir-mapper walks every FHIR page internally
     * and returns the complete result in one response, instead of spice-service looping one
     * cross-service call per page. Used by both {@code OfflineSyncServiceImpl.fetchSyncedMembers}
     * and {@code fetchSyncedData} - the latter switched from {@link #getHouseholdMemberList} because
     * the per-page loop let a single slow/contended HAPI search compound across every page,
     * exceeding the downstream fan-out's retry budget under load (UHIS-2039).
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return Household member List
     * @throws FeignException
     */
    @PostMapping("/household/member/list/v2")
    public List<HouseholdMemberDTO> getHouseholdMemberListV2(@RequestHeader("Authorization") String token,
                                                           @RequestHeader("client") String client,
                                                           @RequestBody RequestDTO requestDTO) throws FeignException;


    /**
     * Update Household member signature
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return HouseholdMemberDTO
     * @throws FeignException
     */
    @PostMapping("/household/member/update-signature")
    public HouseholdMemberDTO updateSignature(@RequestHeader("Authorization") String token,
                                              @RequestHeader("client") String client,
                                              @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * Create followup for household members
     *
     * @param token    auth token
     * @param client   auth client
     * @param followUp - FollowUpDTO Entity
     * @return FollowUpDTO
     * @throws FeignException
     */
    @PostMapping("/follow-up/create")
    public FollowUpDTO createFollowUp(@RequestHeader("Authorization") String token,
                                      @RequestHeader("client") String client,
                                      @RequestBody FollowUpDTO followUp) throws FeignException;

    /**
     * Update followup for household members
     *
     * @param token    auth token
     * @param client   auth client
     * @param followUp - FollowUpDTO Entity
     * @return FollowUpDTO
     * @throws FeignException
     */
    @PostMapping("/follow-up/update")
    FollowUpDTO updateFollowUp(@RequestHeader("Authorization") String token, @RequestHeader("client") String client,
                               @RequestBody FollowUpDTO followUp) throws FeignException;

    /**
     * Updates call register (Spice v1.0 PUT /call-register).
     *
     * @param token                   auth token
     * @param client                  auth client
     * @param callRegisterDetailDTO   call register detail payload
     * @return spice success response body
     * @throws FeignException
     */
    @PutMapping("/call-register")
    ResponseEntity<Object> updateCallRegister(@RequestHeader("Authorization") String token,
                                              @RequestHeader("client") String client,
                                              @RequestBody CallRegisterDetailDTO callRegisterDetailDTO) throws FeignException;

    /**
     * Retrieve followup list.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpDTO List
     * @throws FeignException
     */
    @PostMapping("/follow-up/list")
    List<FollowUpDTO> getFollowUpList(@RequestHeader("Authorization") String token,
                                      @RequestHeader("client") String client,
                                      @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * V2 variant of {@link #getFollowUpList}, used only by
     * {@code OfflineSyncServiceImpl.fetchSyncedFollowUps}.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpDTO List
     * @throws FeignException
     */
    @PostMapping("/follow-up/list/v2")
    List<FollowUpDTO> getFollowUpListV2(@RequestHeader("Authorization") String token,
                                      @RequestHeader("client") String client,
                                      @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * Get followup criteria.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpCriteria
     * @throws FeignException
     */
    @PostMapping("/follow-up/criteria")
    public FollowUpCriteria getFollowUpCriteria(@RequestHeader("Authorization") String token,
                                                @RequestHeader("client") String client,
                                                @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * Get followup criteria.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpCriteria
     * @throws FeignException
     */
    @PostMapping("/follow-up/offline/screening-followups")
    List<FollowUpDTO> getScreeningFollowUps(@RequestHeader("Authorization") String token,
                                            @RequestHeader("client") String client,
                                            @RequestBody PatientRequestDTO requestDTO) throws FeignException;

    /**
     * Get followup criteria.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpCriteria
     * @throws FeignException
     */
    @PostMapping("/follow-up/offline/assessment-followups")
    List<FollowUpDTO> getAssessmentFollowUps(@RequestHeader("Authorization") String token,
                                             @RequestHeader("client") String client,
                                             @RequestBody PatientRequestDTO requestDTO) throws FeignException;

    /**
     * Get followup criteria.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpCriteria
     * @throws FeignException
     */
    @PostMapping("/follow-up/offline/lost-to-followups")
    List<FollowUpDTO> getLostToFollowUps(@RequestHeader("Authorization") String token,
                                         @RequestHeader("client") String client,
                                         @RequestBody PatientRequestDTO requestDTO) throws FeignException;

    /**
     * Get followup criteria.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return FollowUpCriteria
     * @throws FeignException
     */
    @PostMapping("/follow-up/offline/medical-review-followups")
    List<FollowUpDTO> getMedicalReviewFollowUps(@RequestHeader("Authorization") String token,
                                                @RequestHeader("client") String client,
                                                @RequestBody PatientRequestDTO requestDTO) throws FeignException;

    /**
     * Get patient pregnancy information by villages
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return PregnancyInfo List
     * @throws FeignException
     */
    @PostMapping("/patient/pregnancy/info")
    List<PregnancyInfo> getPregnancyInfoByVillages(@RequestHeader("Authorization") String token,
                                                   @RequestHeader("client") String client,
                                                   @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * V2 variant of {@link #getPregnancyInfoByVillages}, used only by
     * {@code OfflineSyncServiceImpl.fetchSyncedPregnancyInfo}.
     *
     * @param token      auth token
     * @param client     auth client
     * @param requestDTO Request DTO
     * @return PregnancyInfo List
     * @throws FeignException
     */
    @PostMapping("/patient/pregnancy/info/v2")
    List<PregnancyInfo> getPregnancyInfoByVillagesV2(@RequestHeader("Authorization") String token,
                                                   @RequestHeader("client") String client,
                                                   @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * Gets member assessment history for all members in the given villages.
     *
     * @param token     auth token
     * @param client    auth client
     * @param requestDTO request with villageIds, optional lastSyncTime, currentSyncTime
     * @return flat list of assessment history items tagged with householdMemberId
     * @throws FeignException
     */
    @PostMapping("/patient/member-assessment-history")
    List<AssessmentHistoryItemDTO> getMemberAssessmentHistory(@RequestHeader("Authorization") String token,
                                                              @RequestHeader("client") String client,
                                                              @RequestBody RequestDTO requestDTO) throws FeignException;

    /**
     * Update member with household details
     *
     * @param token            auth token
     * @param client           auth client
     * @param householdMembers Request DTO
     * @throws FeignException
     */
    @PostMapping("/household-member-link/update-member")
    public void updateMemberLink(@RequestHeader("Authorization") String token, @RequestHeader("client") String client, @RequestBody List<HouseholdMemberDTO> householdMembers) throws FeignException;


    /**
     * Get patient details by village ids
     *
     * @param request - RequestDTO Entity
     * @return List of PatientDetailsDTO entity contains patient details
     */
    @PostMapping("/patient/offline/list")
    List<PatientDetailsDTO> listPatientDetails(@RequestHeader("Authorization") String token,
                                               @RequestHeader("client") String client,
                                               @RequestBody RequestDTO request);

}