package com.aml.demo.consumer;

import com.aml.demo.model.AlertType;
import com.aml.demo.model.RiskLevel;
import com.aml.demo.model.Transaction;
import com.aml.demo.model.TransactionAlert;
import com.aml.demo.repository.AlertRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionConsumerService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AlertRepository alertRepository;

    @Value("${aml.kafka.topics.alerts}")
    private String alertsTopic;

    @Value("${aml.rules.large-amount-threshold:10000}")
    private double largeAmountThreshold;

    @Value("${aml.rules.structuring-threshold:9500}")
    private double structuringThreshold;

    @Value("${aml.rules.suspicious-countries:IR,KP,SY,CU,SD}")
    private String suspiciousCountries;

    // In-memory frequency tracker: accountId -> count within current window
    private final ConcurrentHashMap<String, AtomicInteger> frequencyMap = new ConcurrentHashMap<>();

    @KafkaListener(
        topics = "${aml.kafka.topics.transactions}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "transactionKafkaListenerContainerFactory"
    )
    public void consumeTransaction(Transaction transaction) {
        log.info("Received transaction | ID: {} | From: {} | To: {} | Amount: {} {}",
                transaction.getId(),
                transaction.getFromAccount(),
                transaction.getToAccount(),
                transaction.getAmount(),
                transaction.getCurrency());

        // Run all AML rules
        checkLargeAmount(transaction);
        checkSuspiciousCountry(transaction);
        checkStructuring(transaction);
        checkHighFrequency(transaction);
    }

    // ─── AML Rule 1: Large Amount ─────────────────────────────────────────────
    private void checkLargeAmount(Transaction transaction) {
        if (transaction.getAmount() != null &&
                transaction.getAmount().compareTo(BigDecimal.valueOf(largeAmountThreshold)) >= 0) {

            TransactionAlert alert = TransactionAlert.builder()
                    .transactionId(transaction.getId())
                    .fromAccount(transaction.getFromAccount())
                    .toAccount(transaction.getToAccount())
                    .alertType(AlertType.LARGE_AMOUNT)
                    .riskLevel(RiskLevel.HIGH)
                    .description(String.format(
                        "Transaction amount $%.2f exceeds mandatory reporting threshold of $%.2f",
                        transaction.getAmount().doubleValue(), largeAmountThreshold))
                    .transactionAmount(transaction.getAmount().doubleValue())
                    .country(transaction.getCountry())
                    .build();

            publishAlert(alert);
            log.warn("LARGE_AMOUNT alert | Account: {} | Amount: ${}", 
                    transaction.getFromAccount(), transaction.getAmount());
        }
    }

    // ─── AML Rule 2: Suspicious Country ──────────────────────────────────────
    private void checkSuspiciousCountry(Transaction transaction) {
        if (transaction.getCountry() == null) return;

        List<String> blacklist = Arrays.asList(suspiciousCountries.split(","));
        if (blacklist.contains(transaction.getCountry().trim().toUpperCase())) {

            TransactionAlert alert = TransactionAlert.builder()
                    .transactionId(transaction.getId())
                    .fromAccount(transaction.getFromAccount())
                    .toAccount(transaction.getToAccount())
                    .alertType(AlertType.SUSPICIOUS_COUNTRY)
                    .riskLevel(RiskLevel.CRITICAL)
                    .description(String.format(
                        "Transaction to sanctioned/high-risk country: %s. Amount: $%.2f",
                        transaction.getCountry(), transaction.getAmount() != null ? transaction.getAmount().doubleValue() : 0))
                    .transactionAmount(transaction.getAmount() != null ? transaction.getAmount().doubleValue() : 0)
                    .country(transaction.getCountry())
                    .build();

            publishAlert(alert);
            log.warn("SUSPICIOUS_COUNTRY alert | Account: {} | Country: {}", 
                    transaction.getFromAccount(), transaction.getCountry());
        }
    }

    // ─── AML Rule 3: Structuring / Smurfing ───────────────────────────────────
    private void checkStructuring(Transaction transaction) {
        if (transaction.getAmount() == null) return;

        double amount = transaction.getAmount().doubleValue();
        if (amount >= structuringThreshold && amount < largeAmountThreshold) {

            TransactionAlert alert = TransactionAlert.builder()
                    .transactionId(transaction.getId())
                    .fromAccount(transaction.getFromAccount())
                    .toAccount(transaction.getToAccount())
                    .alertType(AlertType.STRUCTURING)
                    .riskLevel(RiskLevel.HIGH)
                    .description(String.format(
                        "Possible structuring detected: Amount $%.2f is just below the $%.2f reporting threshold (%.1f%% of threshold)",
                        amount, largeAmountThreshold, (amount / largeAmountThreshold) * 100))
                    .transactionAmount(amount)
                    .country(transaction.getCountry())
                    .build();

            publishAlert(alert);
            log.warn("STRUCTURING alert | Account: {} | Amount: ${}", 
                    transaction.getFromAccount(), amount);
        }
    }

    // ─── AML Rule 4: High Frequency (simple in-consumer counter) ─────────────
    // Note: For proper sliding-window frequency detection, see AmlStreamProcessor.
    // This is a simpler rule that counts lifetime transactions per account.
    private void checkHighFrequency(Transaction transaction) {
        String accountId = transaction.getFromAccount();
        int count = frequencyMap
                .computeIfAbsent(accountId, k -> new AtomicInteger(0))
                .incrementAndGet();

        if (count > 0 && count % 10 == 0) {
            TransactionAlert alert = TransactionAlert.builder()
                    .transactionId(transaction.getId())
                    .fromAccount(transaction.getFromAccount())
                    .toAccount(transaction.getToAccount())
                    .alertType(AlertType.HIGH_FREQUENCY)
                    .riskLevel(RiskLevel.MEDIUM)
                    .description(String.format(
                        "Account %s has submitted %d transactions (every 10 is flagged for review)",
                        accountId, count))
                    .transactionAmount(transaction.getAmount() != null ? transaction.getAmount().doubleValue() : 0)
                    .country(transaction.getCountry())
                    .build();

            publishAlert(alert);
            log.warn("HIGH_FREQUENCY alert | Account: {} | Count: {}", accountId, count);
        }
    }

    private void publishAlert(TransactionAlert alert) {
        alertRepository.save(alert);
        kafkaTemplate.send(alertsTopic, alert.getTransactionId(), alert);
        log.info("Alert published to '{}' topic | Type: {} | Risk: {}",
                alertsTopic, alert.getAlertType(), alert.getRiskLevel());
    }
}
