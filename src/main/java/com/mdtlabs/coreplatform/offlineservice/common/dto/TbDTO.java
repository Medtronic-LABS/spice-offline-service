package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

/**
 * <p>
 * This is a DTO class for TB Details.
 * <p>
 *
 * @author Denisha.J Created on Feb 04, 2025.
 */

@Data
public class TbDTO {

    private TBScreeningDTO tbScreening;

    private ContactTracingDTO contactTracing;
}
