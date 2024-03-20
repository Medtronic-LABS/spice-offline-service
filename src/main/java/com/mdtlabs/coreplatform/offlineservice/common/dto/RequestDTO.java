package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

/**
 * <p>
 * This is a DTO class for a common request.
 * </p>
 *
 */
@Data
public class RequestDTO {

    private String requestId;
    private List<String> villages;
    private int skip;
    private int limit;

}
