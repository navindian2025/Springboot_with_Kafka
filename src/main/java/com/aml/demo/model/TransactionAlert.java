package com.aml.demo.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransactionAlert {

    @Builder.Default
    private String id = UUID.randomUUID().toString();

    private String transactionId;

    private String fromAccount;

    private String toAccount;

    private AlertType alertType;

    private RiskLevel riskLevel;

    private String description;

    private double transactionAmount;

    private String country;

    @Builder.Default
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime timestamp = LocalDateTime.now();

    /** Whether a compliance officer has reviewed this alert */
    @Builder.Default
    private boolean reviewed = false;
}
