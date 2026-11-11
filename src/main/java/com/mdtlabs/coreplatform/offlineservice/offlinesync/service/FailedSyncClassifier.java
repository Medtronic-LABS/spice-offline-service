package com.mdtlabs.coreplatform.offlineservice.offlinesync.service;

import java.util.List;
import java.util.regex.Pattern;

import com.mdtlabs.coreplatform.offlineservice.common.Constants;

/**
 * Decides from a Failed row's error_message whether re-queuing it is worth trying.
 * <p>
 * TRANSIENT errors came from a dependency being briefly down. DETERMINISTIC errors come from the payload
 * itself (for example a HAPI validation failure) and fail the same way every time until the code is fixed.
 * BLANK covers rows whose error was never stored (a Feign 401 body is empty), such as a JOB_USER outage.
 * DUPLICATE covers rows rejected at ingestion for reusing a txnId another record in the same request
 * already holds, including the members of such a Household; these are never retried.
 * </p>
 */
public final class FailedSyncClassifier {

    public enum Category { TRANSIENT, BLANK, DETERMINISTIC, DUPLICATE, UNKNOWN }

    private static final List<Pattern> TRANSIENT = List.of(
            Pattern.compile("Connection refused"), Pattern.compile("Connection reset"),
            Pattern.compile("Read timed out"), Pattern.compile("Connect(ion)? timed out"),
            Pattern.compile("Service Unavailable"), Pattern.compile("Bad Gateway"),
            Pattern.compile("Gateway Time-?out"), Pattern.compile("UnknownHost"),
            Pattern.compile("No route to host"), Pattern.compile("RetryableException"),
            Pattern.compile("\\[50[234]\\] during"));

    private static final List<Pattern> DETERMINISTIC = List.of(
            Pattern.compile("StackOverflowError"), Pattern.compile("HAPI-\\d+"),
            Pattern.compile("Household Member not Found"), Pattern.compile("\"errorCode\":\\s*4\\d\\d"));

    private FailedSyncClassifier() {
    }

    /**
     * @param errorMessage the stored error, may be null
     * @return the category; DUPLICATE wins over every pattern, DETERMINISTIC over TRANSIENT
     */
    public static Category classify(String errorMessage) {
        if (errorMessage == null || errorMessage.isBlank()) {
            return Category.BLANK;
        }
        if (errorMessage.contains(Constants.DUPLICATE_TXN_ID_ERROR)) {
            return Category.DUPLICATE;
        }
        if (DETERMINISTIC.stream().anyMatch(p -> p.matcher(errorMessage).find())) {
            return Category.DETERMINISTIC;
        }
        if (TRANSIENT.stream().anyMatch(p -> p.matcher(errorMessage).find())) {
            return Category.TRANSIENT;
        }
        return Category.UNKNOWN;
    }
}
