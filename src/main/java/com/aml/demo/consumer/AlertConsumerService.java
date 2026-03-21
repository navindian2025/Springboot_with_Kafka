package com.aml.demo.consumer;

import com.aml.demo.model.TransactionAlert;
import com.aml.demo.repository.AlertRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class AlertConsumerService {

    private final AlertRepository alertRepository;

    @KafkaListener(
        topics = "${aml.kafka.topics.alerts}",
        groupId = "${spring.kafka.consumer.group-id}-alerts",
        containerFactory = "alertKafkaListenerContainerFactory"
    )
    public void consumeAlert(TransactionAlert alert) {
        // Persist (upsert — may already exist from TransactionConsumerService)
        alertRepository.save(alert);

        log.info("ALERT RECEIVED | Type: {} | Risk: {} | Account: {} -> {} | Amount: ${} | Country: {}",
                alert.getAlertType(),
                alert.getRiskLevel(),
                alert.getFromAccount(),
                alert.getToAccount(),
                String.format("%.2f", alert.getTransactionAmount()),
                alert.getCountry() != null ? alert.getCountry() : "N/A");

        // Simulate compliance notification for CRITICAL alerts
        if (alert.getRiskLevel() != null) {
            switch (alert.getRiskLevel()) {
                case CRITICAL:
                    log.error("CRITICAL ALERT - Compliance officer notification triggered! | {}", alert.getDescription());
                    break;
                case HIGH:
                    log.warn("HIGH RISK ALERT - Queued for senior review | {}", alert.getDescription());
                    break;
                case MEDIUM:
                    log.warn("MEDIUM RISK ALERT - Standard review queue | {}", alert.getDescription());
                    break;
                case LOW:
                    log.info("LOW RISK ALERT - Logged for monthly review | {}", alert.getDescription());
                    break;
                default:
                    log.info("UNKNOWN RISK LEVEL for alert: {}", alert.getId());
            }
        }
    }
}
