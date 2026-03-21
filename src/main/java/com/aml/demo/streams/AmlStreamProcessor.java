package com.aml.demo.streams;

import com.aml.demo.model.AlertType;
import com.aml.demo.model.RiskLevel;
import com.aml.demo.model.Transaction;
import com.aml.demo.model.TransactionAlert;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;

@Slf4j
@Configuration
public class AmlStreamProcessor {

    @Value("${aml.kafka.topics.transactions}")
    private String transactionsTopic;

    @Value("${aml.kafka.topics.high-risk-transactions}")
    private String highRiskTopic;

    @Value("${aml.kafka.topics.frequency-alerts}")
    private String frequencyAlertsTopic;

    @Value("${aml.rules.large-amount-threshold:10000}")
    private double largeAmountThreshold;

    @Value("${aml.rules.high-frequency-count:5}")
    private int highFrequencyCount;

    @Value("${aml.rules.suspicious-countries:IR,KP,SY,CU,SD}")
    private String suspiciousCountries;

    private final ObjectMapper objectMapper;

    public AmlStreamProcessor() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Bean
    public KStream<String, String> amlStreamsTopology(StreamsBuilder streamsBuilder) {
        // Read from transactions topic as raw String JSON
        KStream<String, String> transactionStream = streamsBuilder
                .stream(transactionsTopic, Consumed.with(Serdes.String(), Serdes.String()));

        // ─── Branch 1: Large Amount → high-risk-transactions topic ─────────────
        transactionStream
                .filter((accountId, txJson) -> {
                    try {
                        Transaction tx = objectMapper.readValue(txJson, Transaction.class);
                        return tx.getAmount() != null &&
                               tx.getAmount().compareTo(BigDecimal.valueOf(largeAmountThreshold)) >= 0;
                    } catch (Exception e) {
                        log.error("Streams - large-amount filter error: {}", e.getMessage());
                        return false;
                    }
                })
                .peek((key, txJson) -> log.info("Streams: Large amount transaction detected | Key: {}", key))
                .to(highRiskTopic, Produced.with(Serdes.String(), Serdes.String()));

        // ─── Branch 2: Suspicious Country → high-risk-transactions topic ────────
        List<String> blacklistedCountries = Arrays.asList(suspiciousCountries.split(","));

        transactionStream
                .filter((accountId, txJson) -> {
                    try {
                        Transaction tx = objectMapper.readValue(txJson, Transaction.class);
                        return tx.getCountry() != null &&
                               blacklistedCountries.contains(tx.getCountry().trim().toUpperCase());
                    } catch (Exception e) {
                        log.error("Streams - country filter error: {}", e.getMessage());
                        return false;
                    }
                })
                .peek((key, txJson) -> log.info("Streams: Suspicious country transaction detected | Key: {}", key))
                .to(highRiskTopic, Produced.with(Serdes.String(), Serdes.String()));

        // ─── Branch 3: High Frequency — Tumbling Window (1 min per account) ────
        // Count transactions per account key in a 1-minute tumbling window.
        // When count exceeds threshold, an alert JSON is output to frequency-alerts topic.
        transactionStream
                .groupByKey()
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(1)))
                .count()
                .toStream()
                .filter((windowedKey, count) -> count != null && count >= highFrequencyCount)
                .peek((windowedKey, count) ->
                    log.warn("Streams: HIGH FREQUENCY | Account: {} | Count: {} in 1-min window",
                            windowedKey.key(), count))
                .map((windowedKey, count) ->
                    KeyValue.pair(windowedKey.key(), buildFrequencyAlertJson(windowedKey.key(), count))
                )
                .to(frequencyAlertsTopic, Produced.with(Serdes.String(), Serdes.String()));

        log.info("AML Kafka Streams topology built successfully");
        return transactionStream;
    }

    private String buildFrequencyAlertJson(String accountId, long count) {
        try {
            TransactionAlert alert = TransactionAlert.builder()
                    .fromAccount(accountId)
                    .alertType(AlertType.HIGH_FREQUENCY)
                    .riskLevel(RiskLevel.HIGH)
                    .description(String.format(
                        "Account %s sent %d transactions within a 1-minute window (threshold: %d). Possible automated fraud.",
                        accountId, count, highFrequencyCount))
                    .build();
            return objectMapper.writeValueAsString(alert);
        } catch (Exception e) {
            log.error("Error building frequency alert JSON: {}", e.getMessage());
            return "{}";
        }
    }
}
