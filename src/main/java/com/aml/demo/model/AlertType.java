package com.aml.demo.model;

/**
 * Types of AML fraud/compliance alerts.
 */
public enum AlertType {

    /** Transaction amount exceeds $10,000 reporting threshold */
    LARGE_AMOUNT,

    /** Multiple transactions from same account within a short window */
    HIGH_FREQUENCY,

    /** Transaction destination is a FATF high-risk or sanctioned country */
    SUSPICIOUS_COUNTRY,

    /** Multiple transactions just below the reporting threshold (structuring / smurfing) */
    STRUCTURING,

    /** Transaction amount is unusually large relative to account history */
    UNUSUAL_AMOUNT,

    /** Combination of multiple risk factors */
    COMPOSITE_RISK
}
