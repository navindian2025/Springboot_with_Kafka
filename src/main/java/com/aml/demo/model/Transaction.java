package com.aml.demo.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Transaction {

    @Builder.Default
    private String id = UUID.randomUUID().toString();

    private String fromAccount;

    private String toAccount;

    private BigDecimal amount;

    @Builder.Default
    private String currency = "USD";

    /** ISO 3166-1 alpha-2 country code of the recipient */
    private String country;

    /** Optional: wire, crypto, cash, card */
    @Builder.Default
    private String transactionType = "wire";

    /** Optional description of the transfer */
    private String description;

    @Builder.Default
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime timestamp = LocalDateTime.now();

    /** Current status: PENDING, FLAGGED, CLEARED, BLOCKED */
    @Builder.Default
    private String status = "PENDING";
}
