package com.mdtlabs.coreplatform.offlineservice.common.dto;

import lombok.Data;

import java.util.List;

/**
 * Request body for {@code POST /offline-sync/get-hh-data-by-referenceIds}.
 */
@Data
public class ReferenceIdsRequestDTO {

    private List<String> referenceIds;
}
