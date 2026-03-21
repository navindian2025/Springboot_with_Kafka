package com.aml.demo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Value("${aml.kafka.topics.transactions}")
    private String transactionsTopic;

    @Value("${aml.kafka.topics.alerts}")
    private String alertsTopic;

    @Value("${aml.kafka.topics.high-risk-transactions}")
    private String highRiskTopic;

    @Value("${aml.kafka.topics.frequency-alerts}")
    private String frequencyAlertsTopic;

    @Bean
    public NewTopic transactionsTopic() {
        return TopicBuilder.name(transactionsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic alertsTopic() {
        return TopicBuilder.name(alertsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic highRiskTransactionsTopic() {
        return TopicBuilder.name(highRiskTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic frequencyAlertsTopic() {
        return TopicBuilder.name(frequencyAlertsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
