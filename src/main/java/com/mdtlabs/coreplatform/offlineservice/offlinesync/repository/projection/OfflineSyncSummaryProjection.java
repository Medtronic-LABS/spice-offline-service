package com.mdtlabs.coreplatform.offlineservice.offlinesync.repository.projection;

public interface OfflineSyncSummaryProjection {

    Integer getSpiceUserId();

    String getType();

    String getAssessmentType();

    String getStatus();

    Long getCount();

}
